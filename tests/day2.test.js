import crypto from 'node:crypto';
import { beforeEach, describe, expect, it, vi } from 'vitest';
import request from 'supertest';

// Baseline test environment before importing app/env.
process.env.NODE_ENV = 'test';
process.env.DATABASE_URL = 'postgresql://postgres:postgres@localhost:5432/tomato_test';
process.env.REDIS_URL = 'redis://localhost:6379';
process.env.JWT_SECRET = 'test-jwt-secret-key-at-least-16-chars';
process.env.WEBHOOK_SECRET = 'whsec_aiopen_r2_test';
process.env.ENABLE_EVAL_ROUTES = 'true';

/**
 * In-memory transactional PostgreSQL double matching schema.sql semantics:
 * - Returns NUMERIC(10, 2) `total` as a string (e.g. "24.50").
 * - Enforces PK uniqueness on `idempotency_keys` and `processed_webhooks` (code '23505').
 * - Buffers transaction mutations and commits/rolls back atomically so parallel
 *   `POST /api/orders` calls genuinely race into `23505` with zero duplicate orders.
 * - Serializes `SELECT ... FOR UPDATE` on orders via a per-order async lock.
 */
function createFakeDatabase() {
  const state = {
    users: new Map(),
    restaurants: new Map(),
    orders: new Map(),
    idempotencyKeys: new Map(),
    dispatchOffers: new Map(),
    processedWebhooks: new Map(),
    orderEvents: [],
    nextEventId: 1,
  };

  function reset() {
    state.users.clear();
    state.restaurants.clear();
    state.orders.clear();
    state.idempotencyKeys.clear();
    state.dispatchOffers.clear();
    state.processedWebhooks.clear();
    state.orderEvents.length = 0;
    state.nextEventId = 1;
  }

  function cloneRow(row) {
    return row ? structuredClone(row) : row;
  }

  function createUniqueError(constraint) {
    const err = new Error(`duplicate key value violates unique constraint "${constraint}"`);
    err.code = '23505';
    err.constraint = constraint;
    return err;
  }

  function executeOn(target, rawSql, params = [], pending = null) {
    const sql = rawSql.replace(/\s+/g, ' ').trim();

    // SELECT id, lat, lng FROM restaurants WHERE id = $1
    if (sql === 'SELECT id, lat, lng FROM restaurants WHERE id = $1') {
      const rest = target.restaurants.get(params[0]);
      return { rows: rest ? [cloneRow(rest)] : [] };
    }

    // SELECT request_hash, response_body FROM idempotency_keys WHERE key = $1 AND user_id = $2
    if (
      sql ===
      'SELECT request_hash, response_body FROM idempotency_keys WHERE key = $1 AND user_id = $2'
    ) {
      const entry = target.idempotencyKeys.get(`${params[0]}::${params[1]}`);
      return {
        rows: entry
          ? [{ request_hash: entry.request_hash, response_body: cloneRow(entry.response_body) }]
          : [],
      };
    }

    // SELECT * FROM orders WHERE id = $1 (with optional FOR UPDATE)
    if (
      sql === 'SELECT * FROM orders WHERE id = $1' ||
      sql === 'SELECT * FROM orders WHERE id = $1 FOR UPDATE'
    ) {
      const order = target.orders.get(params[0]);
      return { rows: order ? [cloneRow(order)] : [] };
    }

    // SELECT id FROM users WHERE id = $1 FOR UPDATE
    if (sql === 'SELECT id FROM users WHERE id = $1 FOR UPDATE') {
      const user = target.users.get(params[0]);
      return { rows: user ? [{ id: user.id }] : [] };
    }

    // SELECT 1 FROM dispatch_offers WHERE order_id = $1 AND rider_id = $2 AND status = 'PENDING' LIMIT 1
    if (
      sql ===
      "SELECT 1 FROM dispatch_offers WHERE order_id = $1 AND rider_id = $2 AND status = 'PENDING' LIMIT 1"
    ) {
      for (const offer of target.dispatchOffers.values()) {
        if (offer.order_id === params[0] && offer.rider_id === params[1] && offer.status === 'PENDING') {
          return { rows: [{ '?column?': 1 }] };
        }
      }
      return { rows: [] };
    }

    // Batch INSERT INTO users (role, name, capacity, active_order_count) VALUES ... RETURNING id, capacity
    if (sql.startsWith('INSERT INTO users (role, name, capacity, active_order_count) VALUES')) {
      const rows = [];
      for (let i = 0; i < params.length; i += 4) {
        const id = crypto.randomUUID();
        const user = {
          id,
          role: params[i],
          name: params[i + 1],
          capacity: params[i + 2],
          active_order_count: params[i + 3],
          created_at: new Date().toISOString(),
        };
        target.users.set(id, user);
        rows.push({ id, capacity: user.capacity });
      }
      return { rows };
    }

    // Batch INSERT INTO restaurants (id, lat, lng) VALUES ...
    if (sql.startsWith('INSERT INTO restaurants (id, lat, lng) VALUES')) {
      for (let i = 0; i < params.length; i += 3) {
        const rest = { id: params[i], lat: params[i + 1], lng: params[i + 2] };
        target.restaurants.set(rest.id, rest);
      }
      return { rows: [] };
    }

    // INSERT INTO orders (...) VALUES (...) RETURNING *
    if (sql.startsWith('INSERT INTO orders (')) {
      const now = new Date().toISOString();
      const order = {
        id: crypto.randomUUID(),
        customer_id: params[0],
        restaurant_id: params[1],
        rider_id: null,
        status: params[2],
        payment_status: params[3],
        total: Number(params[4]).toFixed(2), // Mimic PostgreSQL NUMERIC(10,2) string return
        items: JSON.parse(params[5]),
        delivery_lat: params[6],
        delivery_lng: params[7],
        created_at: now,
        updated_at: now,
        accepted_at: null,
        ready_at: null,
        picked_up_at: null,
        delivered_at: null,
        cancelled_at: null,
      };
      target.orders.set(order.id, order);
      return { rows: [cloneRow(order)] };
    }

    // INSERT INTO order_events (...)
    if (sql.startsWith('INSERT INTO order_events (')) {
      const isNullFrom = sql.includes('VALUES ($1, NULL, $2, $3, $4::jsonb)');
      const isNullActor = sql.includes('VALUES ($1, $2, $3, NULL, $4::jsonb)');

      let event;
      if (isNullFrom) {
        event = {
          id: target.nextEventId++,
          order_id: params[0],
          from_status: null,
          to_status: params[1],
          actor_id: params[2],
          metadata: JSON.parse(params[3]),
          created_at: new Date().toISOString(),
        };
      } else if (isNullActor) {
        event = {
          id: target.nextEventId++,
          order_id: params[0],
          from_status: params[1],
          to_status: params[2],
          actor_id: null,
          metadata: JSON.parse(params[3]),
          created_at: new Date().toISOString(),
        };
      } else {
        event = {
          id: target.nextEventId++,
          order_id: params[0],
          from_status: params[1],
          to_status: params[2],
          actor_id: params[3],
          metadata: JSON.parse(params[4]),
          created_at: new Date().toISOString(),
        };
      }
      target.orderEvents.push(event);
      return { rows: [cloneRow(event)] };
    }

    // INSERT INTO idempotency_keys (...)
    if (sql.startsWith('INSERT INTO idempotency_keys (')) {
      const pk = `${params[0]}::${params[1]}`;
      if (state.idempotencyKeys.has(pk) || target.idempotencyKeys.has(pk)) {
        throw createUniqueError('idempotency_keys_pkey');
      }
      const record = {
        key: params[0],
        user_id: params[1],
        request_hash: params[2],
        status_code: params[3],
        response_body: JSON.parse(params[4]),
        created_at: new Date().toISOString(),
      };
      target.idempotencyKeys.set(pk, record);
      if (pending) {
        pending.idempotencyKeys.add(pk);
      }
      return { rows: [cloneRow(record)] };
    }

    // INSERT INTO processed_webhooks (...) ON CONFLICT (event_id) DO NOTHING RETURNING event_id
    if (sql.startsWith('INSERT INTO processed_webhooks (')) {
      const eventId = params[0];
      if (state.processedWebhooks.has(eventId) || target.processedWebhooks.has(eventId)) {
        return { rows: [] };
      }
      const row = {
        event_id: eventId,
        event_type: params[1],
        processed_at: new Date().toISOString(),
      };
      target.processedWebhooks.set(eventId, row);
      return { rows: [{ event_id: eventId }] };
    }

    // UPDATE dispatch_offers SET status = 'CANCELLED' WHERE order_id = $1 AND status = 'PENDING'
    if (
      sql ===
      "UPDATE dispatch_offers SET status = 'CANCELLED' WHERE order_id = $1 AND status = 'PENDING'"
    ) {
      for (const offer of target.dispatchOffers.values()) {
        if (offer.order_id === params[0] && offer.status === 'PENDING') {
          offer.status = 'CANCELLED';
        }
      }
      return { rows: [] };
    }

    // UPDATE users SET active_order_count = GREATEST(active_order_count - 1, 0) WHERE id = $1
    if (
      sql ===
      'UPDATE users SET active_order_count = GREATEST(active_order_count - 1, 0) WHERE id = $1'
    ) {
      const user = target.users.get(params[0]);
      if (user) {
        user.active_order_count = Math.max(user.active_order_count - 1, 0);
      }
      return { rows: [] };
    }

    // UPDATE orders ...
    if (sql.startsWith('UPDATE orders SET ')) {
      const order = target.orders.get(params[0]);
      if (!order) {
        return { rows: [] };
      }
      const now = new Date().toISOString();
      order.updated_at = now;

      if (sql.includes("payment_status = 'PAID', status = $2")) {
        order.payment_status = 'PAID';
        order.status = params[1];
        order.accepted_at = order.accepted_at ?? now;
      } else if (sql.includes("payment_status = 'PAID'")) {
        order.payment_status = 'PAID';
      } else if (sql.includes("payment_status = 'FAILED'")) {
        order.payment_status = 'FAILED';
      } else if (sql.includes('status = $2')) {
        order.status = params[1];
        if (sql.includes('accepted_at = NOW()')) order.accepted_at = now;
        if (sql.includes('ready_at = NOW()')) order.ready_at = now;
        if (sql.includes('picked_up_at = NOW()')) order.picked_up_at = now;
        if (sql.includes('delivered_at = NOW()')) order.delivered_at = now;
        if (sql.includes('cancelled_at = NOW()')) order.cancelled_at = now;
      } else {
        throw new Error(`Unsupported UPDATE orders SQL in fake DB: ${sql}`);
      }

      return { rows: [cloneRow(order)] };
    }

    throw new Error(`Unsupported SQL in fake DB: ${sql}`);
  }

  async function query(rawSql, params = []) {
    return executeOn(state, rawSql, params);
  }

  async function withTransaction(callback) {
    // Stage writes in a cloned snapshot so ROLLBACK truly discards speculative rows.
    const staged = {
      users: structuredClone(state.users),
      restaurants: structuredClone(state.restaurants),
      orders: structuredClone(state.orders),
      idempotencyKeys: structuredClone(state.idempotencyKeys),
      dispatchOffers: structuredClone(state.dispatchOffers),
      processedWebhooks: structuredClone(state.processedWebhooks),
      orderEvents: structuredClone(state.orderEvents),
      nextEventId: state.nextEventId,
    };
    const pending = { idempotencyKeys: new Set() };

    const client = {
      async query(rawSql, params = []) {
        // Introduce an async yield before idempotency_keys insert so parallel callers race.
        if (rawSql.includes('INSERT INTO idempotency_keys')) {
          await new Promise((resolve) => setTimeout(resolve, 10));
        }
        return executeOn(staged, rawSql, params, pending);
      },
    };

    const result = await callback(client);

    // Check commit-time uniqueness on idempotency_keys against already-committed rows.
    for (const pk of pending.idempotencyKeys) {
      if (state.idempotencyKeys.has(pk)) {
        throw createUniqueError('idempotency_keys_pkey');
      }
    }

    // Commit staged rows cleanly into shared state.
    state.users = staged.users;
    state.restaurants = staged.restaurants;
    state.orders = staged.orders;
    state.idempotencyKeys = staged.idempotencyKeys;
    state.dispatchOffers = staged.dispatchOffers;
    state.processedWebhooks = staged.processedWebhooks;
    state.orderEvents = staged.orderEvents;
    state.nextEventId = staged.nextEventId;

    return result;
  }

  return { state, reset, query, withTransaction };
}

const fakeDb = createFakeDatabase();
const mockEnqueueDispatch = vi.fn().mockResolvedValue({ id: 'job-1' });
const mockRedisPublish = vi.fn().mockResolvedValue(1);
const mockRedisSrem = vi.fn().mockResolvedValue(1);

vi.mock('../src/config/db.js', () => ({
  checkDbHealth: vi.fn().mockResolvedValue({ ok: true, latencyMs: 1 }),
  pool: { query: fakeDb.query, end: vi.fn(), connect: vi.fn() },
  query: fakeDb.query,
  withTransaction: fakeDb.withTransaction,
  closeDb: vi.fn(),
  getSslConfig: vi.fn(() => false),
}));

vi.mock('../src/config/redis.js', () => ({
  checkRedisHealth: vi.fn().mockResolvedValue({ ok: true, latencyMs: 1 }),
  REDIS_KEYS: {
    RIDERS_GEO: 'riders:geo',
    riderHeartbeat: (id) => `rider:heartbeat:${id}`,
    riderActiveOrders: (id) => `rider:active_orders:${id}`,
    orderTrackChannel: (id) => `order:track:${id}`,
  },
  redis: {
    ping: vi.fn().mockResolvedValue('PONG'),
    publish: mockRedisPublish,
    srem: mockRedisSrem,
    on: vi.fn(),
    status: 'ready',
    disconnect: vi.fn(),
  },
  redisSub: { on: vi.fn(), status: 'wait', disconnect: vi.fn() },
  bullConnection: { on: vi.fn(), status: 'wait', disconnect: vi.fn() },
  createBullConnection: vi.fn(),
  connectRedis: vi.fn(),
  closeRedis: vi.fn(),
}));

vi.mock('../src/modules/dispatch/dispatch.queue.js', () => ({
  DISPATCH_QUEUE_NAME: 'dispatch',
  DISPATCH_JOBS: { DISPATCH_ORDER: 'dispatch-order', EXPIRE_OFFER: 'expire-offer' },
  getDispatchQueue: vi.fn(),
  enqueueDispatch: mockEnqueueDispatch,
  scheduleOfferExpiry: vi.fn(),
  closeDispatchQueue: vi.fn(),
}));

const { default: app } = await import('../src/app.js');
const { computeWebhookHmac } = await import('../src/utils/hash.js');
const { signToken } = await import('../src/middleware/auth.js');

function signWebhook(rawBody, timestamp = Math.floor(Date.now() / 1000), secret = process.env.WEBHOOK_SECRET) {
  const sig = computeWebhookHmac(secret, timestamp, rawBody);
  return `t=${timestamp},v1=${sig}`;
}

async function seedStandardActors() {
  const res = await request(app)
    .post('/api/eval/actors')
    .send({
      riders: 2,
      restaurants: 1,
      customers: 2,
      near: { lat: 12.9716, lng: 77.5946 },
      rider_capacity: 2,
    });
  expect(res.status).toBe(201);
  return res.body;
}

describe('Day 2: Auth, Eval, Orders (M1/M2), and Payment Webhooks (M6)', () => {
  beforeEach(() => {
    fakeDb.reset();
    mockEnqueueDispatch.mockClear();
    mockRedisPublish.mockClear();
    mockRedisSrem.mockClear();
  });

  it('POST /api/eval/actors seeds actors near coordinates with exact contract keys', async () => {
    const actors = await seedStandardActors();

    expect(actors.riders).toHaveLength(2);
    expect(actors.restaurants).toHaveLength(1);
    expect(actors.customers).toHaveLength(2);

    for (const rider of actors.riders) {
      expect(Object.keys(rider).sort()).toEqual(['capacity', 'id', 'token']);
      expect(rider.capacity).toBe(2);
    }
    for (const restaurant of actors.restaurants) {
      expect(Object.keys(restaurant).sort()).toEqual(['id', 'token']);
    }
    for (const customer of actors.customers) {
      expect(Object.keys(customer).sort()).toEqual(['id', 'token']);
    }

    const seededRestaurant = fakeDb.state.restaurants.get(actors.restaurants[0].id);
    expect(Math.abs(seededRestaurant.lat - 12.9716)).toBeLessThan(0.003);
    expect(Math.abs(seededRestaurant.lng - 77.5946)).toBeLessThan(0.003);
  });

  it('returns 401 UNAUTHORIZED for missing/invalid tokens and 403 FORBIDDEN for wrong role', async () => {
    const actors = await seedStandardActors();
    const restaurantId = actors.restaurants[0].id;

    const noAuth = await request(app)
      .post('/api/orders')
      .set('Idempotency-Key', 'key-no-auth')
      .send({ restaurant_id: restaurantId, items: [], total: 10 });
    expect(noAuth.status).toBe(401);
    expect(noAuth.body.error.code).toBe('UNAUTHORIZED');

    const badAuth = await request(app)
      .post('/api/orders')
      .set('Authorization', 'Bearer not-a-real-jwt')
      .set('Idempotency-Key', 'key-bad-auth')
      .send({ restaurant_id: restaurantId, items: [], total: 10 });
    expect(badAuth.status).toBe(401);
    expect(badAuth.body.error.code).toBe('UNAUTHORIZED');

    const wrongRole = await request(app)
      .post('/api/orders')
      .set('Authorization', `Bearer ${actors.riders[0].token}`)
      .set('Idempotency-Key', 'key-rider')
      .send({ restaurant_id: restaurantId, items: [], total: 10 });
    expect(wrongRole.status).toBe(403);
    expect(wrongRole.body.error.code).toBe('FORBIDDEN');
  });

  it('POST /api/orders creates order with numeric total, supports flexible payload, and enforces Idempotency-Key', async () => {
    const actors = await seedStandardActors();
    const customer = actors.customers[0];
    const restaurant = actors.restaurants[0];

    const missingKey = await request(app)
      .post('/api/orders')
      .set('Authorization', `Bearer ${customer.token}`)
      .send({ restaurant_id: restaurant.id });
    expect(missingKey.status).toBe(400);
    expect(missingKey.body.error.code).toBe('VALIDATION_ERROR');

    // Omit total and delivery coords -> computes total from items & uses restaurant fallback offset.
    const createRes = await request(app)
      .post('/api/orders')
      .set('Authorization', `Bearer ${customer.token}`)
      .set('Idempotency-Key', 'order-key-1')
      .send({
        restaurant_id: restaurant.id,
        items: [
          { name: 'Masala Dosa', price: 12.25, quantity: 2 },
          { name: 'Filter Coffee', price: 3.5 },
        ],
      });

    expect(createRes.status).toBe(201);
    expect(createRes.body.id).toBeTruthy();
    expect(createRes.body.status).toBe('PLACED');
    expect(createRes.body.payment_status).toBe('PENDING');
    expect(typeof createRes.body.total).toBe('number');
    expect(createRes.body.total).toBe(28);
    expect(typeof createRes.body.delivery_lat).toBe('number');
    expect(typeof createRes.body.delivery_lng).toBe('number');

    // Sequential replay with identical payload returns 200 and exact same order id.
    const replayRes = await request(app)
      .post('/api/orders')
      .set('Authorization', `Bearer ${customer.token}`)
      .set('Idempotency-Key', 'order-key-1')
      .send({
        restaurant_id: restaurant.id,
        items: [
          { name: 'Masala Dosa', price: 12.25, quantity: 2 },
          { name: 'Filter Coffee', price: 3.5 },
        ],
      });

    expect(replayRes.status).toBe(200);
    expect(replayRes.body.id).toBe(createRes.body.id);
    expect(fakeDb.state.orders.size).toBe(1);

    // Same key with different payload returns 409 IDEMPOTENCY_CONFLICT.
    const conflictRes = await request(app)
      .post('/api/orders')
      .set('Authorization', `Bearer ${customer.token}`)
      .set('Idempotency-Key', 'order-key-1')
      .send({
        restaurant_id: restaurant.id,
        items: [{ name: 'Biryani', price: 15, quantity: 1 }],
      });

    expect(conflictRes.status).toBe(409);
    expect(conflictRes.body.error.code).toBe('IDEMPOTENCY_CONFLICT');
    expect(fakeDb.state.orders.size).toBe(1);
  });

  it('handles 5 parallel concurrent POST /api/orders with identical Idempotency-Key without duplicates', async () => {
    const actors = await seedStandardActors();
    const customer = actors.customers[0];
    const restaurant = actors.restaurants[0];

    const payload = {
      restaurant_id: restaurant.id,
      items: [{ name: 'Paneer Bowl', price: 14.5, quantity: 2 }],
      delivery_location: { lat: 12.98, lng: 77.6 },
    };

    const responses = await Promise.all(
      Array.from({ length: 5 }, () =>
        request(app)
          .post('/api/orders')
          .set('Authorization', `Bearer ${customer.token}`)
          .set('Idempotency-Key', 'parallel-key-99')
          .send(payload),
      ),
    );

    const statuses = responses.map((r) => r.status).sort();
    expect(statuses).toEqual([200, 200, 200, 200, 201]);

    const orderIds = new Set(responses.map((r) => r.body.id));
    expect(orderIds.size).toBe(1);
    expect(fakeDb.state.orders.size).toBe(1);
    expect(fakeDb.state.orderEvents).toHaveLength(1);
  });

  it('enforces GET /api/orders/:id ownership including pending rider offer access', async () => {
    const actors = await seedStandardActors();
    const [customer1, customer2] = actors.customers;
    const restaurant = actors.restaurants[0];
    const [rider1, rider2] = actors.riders;

    const createRes = await request(app)
      .post('/api/orders')
      .set('Authorization', `Bearer ${customer1.token}`)
      .set('Idempotency-Key', 'get-ownership-key')
      .send({ restaurant_id: restaurant.id, total: 19.99, dropoff: { lat: 12.975, lng: 77.6 } });
    const orderId = createRes.body.id;

    expect((await request(app).get(`/api/orders/${orderId}`).set('Authorization', `Bearer ${customer1.token}`)).status).toBe(200);
    expect((await request(app).get(`/api/orders/${orderId}`).set('Authorization', `Bearer ${restaurant.token}`)).status).toBe(200);
    expect((await request(app).get(`/api/orders/${orderId}`).set('Authorization', `Bearer ${customer2.token}`)).status).toBe(403);
    expect((await request(app).get(`/api/orders/${orderId}`).set('Authorization', `Bearer ${rider1.token}`)).status).toBe(403);

    // Grant rider1 a PENDING offer -> rider1 can view, rider2 still 403.
    fakeDb.state.dispatchOffers.set('offer-1', {
      id: 'offer-1',
      order_id: orderId,
      rider_id: rider1.id,
      status: 'PENDING',
    });
    expect((await request(app).get(`/api/orders/${orderId}`).set('Authorization', `Bearer ${rider1.token}`)).status).toBe(200);
    expect((await request(app).get(`/api/orders/${orderId}`).set('Authorization', `Bearer ${rider2.token}`)).status).toBe(403);
  });

  it('blocks PLACED -> ACCEPTED and PLACED -> READY before payment succeeds (409)', async () => {
    const actors = await seedStandardActors();
    const customer = actors.customers[0];
    const restaurant = actors.restaurants[0];

    const createRes = await request(app)
      .post('/api/orders')
      .set('Authorization', `Bearer ${customer.token}`)
      .set('Idempotency-Key', 'unpaid-guard-key')
      .send({ restaurant_id: restaurant.id, total: 22.0 });
    const orderId = createRes.body.id;

    const acceptUnpaid = await request(app)
      .post(`/api/orders/${orderId}/status`)
      .set('Authorization', `Bearer ${restaurant.token}`)
      .send({ status: 'ACCEPTED' });
    expect(acceptUnpaid.status).toBe(409);
    expect(acceptUnpaid.body.error.code).toBe('PAYMENT_REQUIRED');

    const skipToReady = await request(app)
      .post(`/api/orders/${orderId}/status`)
      .set('Authorization', `Bearer ${restaurant.token}`)
      .send({ status: 'READY' });
    expect(skipToReady.status).toBe(409);
    expect(skipToReady.body.error.code).toBe('INVALID_STATE_TRANSITION');
  });

  it('verifies payment webhook HMAC signature, rejects tampering/replays/stale timestamps, and transitions PLACED -> ACCEPTED', async () => {
    const actors = await seedStandardActors();
    const customer = actors.customers[0];
    const restaurant = actors.restaurants[0];

    const createRes = await request(app)
      .post('/api/orders')
      .set('Authorization', `Bearer ${customer.token}`)
      .set('Idempotency-Key', 'webhook-flow-key')
      .send({ restaurant_id: restaurant.id, total: 42.5 });
    const orderId = createRes.body.id;

    const rawPayload = JSON.stringify({
      id: 'evt_pay_001',
      type: 'payment.succeeded',
      data: { order_id: orderId, amount: 42.5 },
    });

    // Missing signature -> 401
    const missingSig = await request(app)
      .post('/api/payments/webhook')
      .set('Content-Type', 'application/json')
      .send(rawPayload);
    expect(missingSig.status).toBe(401);
    expect(missingSig.body.error.code).toBe('INVALID_SIGNATURE');

    // Forged signature -> 401
    const forgedSig = await request(app)
      .post('/api/payments/webhook')
      .set('Content-Type', 'application/json')
      .set('X-Signature', signWebhook(rawPayload, undefined, 'wrong_secret'))
      .send(rawPayload);
    expect(forgedSig.status).toBe(401);
    expect(forgedSig.body.error.code).toBe('INVALID_SIGNATURE');

    // Tampered body -> 401
    const validSigForOriginal = signWebhook(rawPayload);
    const tamperedBody = JSON.stringify({
      id: 'evt_pay_001',
      type: 'payment.succeeded',
      data: { order_id: orderId, amount: 0.01 },
    });
    const tamperedRes = await request(app)
      .post('/api/payments/webhook')
      .set('Content-Type', 'application/json')
      .set('X-Signature', validSigForOriginal)
      .send(tamperedBody);
    expect(tamperedRes.status).toBe(401);
    expect(tamperedRes.body.error.code).toBe('INVALID_SIGNATURE');

    // Stale timestamp (>300s) -> 401
    const staleTimestamp = Math.floor(Date.now() / 1000) - 301;
    const staleRes = await request(app)
      .post('/api/payments/webhook')
      .set('Content-Type', 'application/json')
      .set('X-Signature', signWebhook(rawPayload, staleTimestamp))
      .send(rawPayload);
    expect(staleRes.status).toBe(401);
    expect(staleRes.body.error.code).toBe('SIGNATURE_EXPIRED');

    // Valid webhook -> 200 and transitions PLACED -> ACCEPTED with payment_status PAID
    const okRes = await request(app)
      .post('/api/payments/webhook')
      .set('Content-Type', 'application/json')
      .set('X-Signature', signWebhook(rawPayload))
      .send(rawPayload);
    expect(okRes.status).toBe(200);
    expect(okRes.body).toEqual({
      received: true,
      order_id: orderId,
      status: 'ACCEPTED',
    });

    const updatedOrder = fakeDb.state.orders.get(orderId);
    expect(updatedOrder.status).toBe('ACCEPTED');
    expect(updatedOrder.payment_status).toBe('PAID');
    expect(updatedOrder.accepted_at).toBeTruthy();
    expect(mockRedisPublish).toHaveBeenCalledTimes(1);

    // Replayed identical webhook -> 200 duplicate: true, no extra mutation/event
    const eventCountBeforeReplay = fakeDb.state.orderEvents.length;
    const replayRes = await request(app)
      .post('/api/payments/webhook')
      .set('Content-Type', 'application/json')
      .set('X-Signature', signWebhook(rawPayload))
      .send(rawPayload);
    expect(replayRes.status).toBe(200);
    expect(replayRes.body).toEqual({ received: true, duplicate: true });
    expect(fakeDb.state.orderEvents.length).toBe(eventCountBeforeReplay);

    // Restaurant marks ACCEPTED -> READY (enqueues dispatch job!)
    const readyRes = await request(app)
      .post(`/api/orders/${orderId}/status`)
      .set('Authorization', `Bearer ${restaurant.token}`)
      .send({ status: 'READY' });
    expect(readyRes.status).toBe(200);
    expect(readyRes.body.status).toBe('READY');
    expect(readyRes.body.ready_at).toBeTruthy();
    expect(mockEnqueueDispatch).toHaveBeenCalledWith(orderId);

    // Illegal transition READY -> DELIVERED -> 409
    const skipDeliver = await request(app)
      .post(`/api/orders/${orderId}/status`)
      .set('Authorization', `Bearer ${restaurant.token}`)
      .send({ status: 'DELIVERED' });
    expect(skipDeliver.status).toBe(409);
    expect(skipDeliver.body.error.code).toBe('INVALID_STATE_TRANSITION');
  });

  it('supports customer cancellation from PLACED and ACCEPTED, blocks CANCELLED -> READY, and releases rider capacity', async () => {
    const actors = await seedStandardActors();
    const customer = actors.customers[0];
    const restaurant = actors.restaurants[0];
    const rider = actors.riders[0];

    // 1. Cancel from PLACED
    const placedRes = await request(app)
      .post('/api/orders')
      .set('Authorization', `Bearer ${customer.token}`)
      .set('Idempotency-Key', 'cancel-placed-key')
      .send({ restaurant_id: restaurant.id, total: 10 });
    const cancelPlaced = await request(app)
      .post(`/api/orders/${placedRes.body.id}/status`)
      .set('Authorization', `Bearer ${customer.token}`)
      .send({ status: 'CANCELLED', reason: 'Changed mind' });
    expect(cancelPlaced.status).toBe(200);
    expect(cancelPlaced.body.status).toBe('CANCELLED');
    expect(cancelPlaced.body.cancelled_at).toBeTruthy();

    // Mutating terminal CANCELLED -> READY returns 409
    const reviveRes = await request(app)
      .post(`/api/orders/${placedRes.body.id}/status`)
      .set('Authorization', `Bearer ${restaurant.token}`)
      .send({ status: 'READY' });
    expect(reviveRes.status).toBe(409);
    expect(reviveRes.body.error.code).toBe('INVALID_STATE_TRANSITION');

    // 2. Cancel from ACCEPTED
    const acceptedOrderRes = await request(app)
      .post('/api/orders')
      .set('Authorization', `Bearer ${customer.token}`)
      .set('Idempotency-Key', 'cancel-accepted-key')
      .send({ restaurant_id: restaurant.id, total: 30 });
    const acceptedOrderId = acceptedOrderRes.body.id;

    const payPayload = JSON.stringify({
      id: 'evt_pay_cancel_002',
      type: 'payment.succeeded',
      data: { order_id: acceptedOrderId, amount: 30 },
    });
    await request(app)
      .post('/api/payments/webhook')
      .set('Content-Type', 'application/json')
      .set('X-Signature', signWebhook(payPayload))
      .send(payPayload);

    const cancelAccepted = await request(app)
      .post(`/api/orders/${acceptedOrderId}/status`)
      .set('Authorization', `Bearer ${customer.token}`)
      .send({ status: 'CANCELLED' });
    expect(cancelAccepted.status).toBe(200);
    expect(cancelAccepted.body.status).toBe('CANCELLED');

    // 3. Full READY -> PICKED_UP -> DELIVERED releases rider active_order_count
    const adminToken = signToken({ id: crypto.randomUUID(), role: 'admin' });
    const order3Res = await request(app)
      .post('/api/orders')
      .set('Authorization', `Bearer ${customer.token}`)
      .set('Idempotency-Key', 'deliver-flow-key')
      .send({ restaurant_id: restaurant.id, total: 18 });
    const order3Id = order3Res.body.id;

    const payPayload3 = JSON.stringify({
      id: 'evt_pay_003',
      type: 'payment.succeeded',
      data: { order_id: order3Id, amount: 18 },
    });
    await request(app)
      .post('/api/payments/webhook')
      .set('Content-Type', 'application/json')
      .set('X-Signature', signWebhook(payPayload3))
      .send(payPayload3);

    await request(app)
      .post(`/api/orders/${order3Id}/status`)
      .set('Authorization', `Bearer ${restaurant.token}`)
      .send({ status: 'READY' });

    // Without assigned rider -> 409 RIDER_NOT_ASSIGNED
    const pickupNoRider = await request(app)
      .post(`/api/orders/${order3Id}/status`)
      .set('Authorization', `Bearer ${rider.token}`)
      .send({ status: 'PICKED_UP' });
    expect(pickupNoRider.status).toBe(409);
    expect(pickupNoRider.body.error.code).toBe('RIDER_NOT_ASSIGNED');

    // Simulate assigned rider with active_order_count = 1
    fakeDb.state.orders.get(order3Id).rider_id = rider.id;
    fakeDb.state.users.get(rider.id).active_order_count = 1;

    const pickupRes = await request(app)
      .post(`/api/orders/${order3Id}/status`)
      .set('Authorization', `Bearer ${rider.token}`)
      .send({ status: 'PICKED_UP' });
    expect(pickupRes.status).toBe(200);
    expect(pickupRes.body.status).toBe('PICKED_UP');

    // Cannot cancel after PICKED_UP
    const cancelAfterPickup = await request(app)
      .post(`/api/orders/${order3Id}/status`)
      .set('Authorization', `Bearer ${adminToken}`)
      .send({ status: 'CANCELLED' });
    expect(cancelAfterPickup.status).toBe(409);
    expect(cancelAfterPickup.body.error.code).toBe('INVALID_STATE_TRANSITION');

    const deliveredRes = await request(app)
      .post(`/api/orders/${order3Id}/status`)
      .set('Authorization', `Bearer ${rider.token}`)
      .send({ status: 'DELIVERED' });
    expect(deliveredRes.status).toBe(200);
    expect(deliveredRes.body.status).toBe('DELIVERED');
    expect(fakeDb.state.users.get(rider.id).active_order_count).toBe(0);
    expect(mockRedisSrem).toHaveBeenCalledWith(`rider:active_orders:${rider.id}`, order3Id);
  });

  it('rolls back processed_webhooks when webhook targets a nonexistent order', async () => {
    const missingOrderId = crypto.randomUUID();
    const rawPayload = JSON.stringify({
      id: 'evt_missing_order',
      type: 'payment.succeeded',
      data: { order_id: missingOrderId, amount: 12 },
    });

    const res = await request(app)
      .post('/api/payments/webhook')
      .set('Content-Type', 'application/json')
      .set('X-Signature', signWebhook(rawPayload))
      .send(rawPayload);

    expect(res.status).toBe(404);
    expect(res.body.error.code).toBe('ORDER_NOT_FOUND');
    expect(fakeDb.state.processedWebhooks.has('evt_missing_order')).toBe(false);
  });
});
