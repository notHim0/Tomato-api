import crypto from 'node:crypto';
import { EventEmitter } from 'node:events';
import http from 'node:http';
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from 'vitest';
import request from 'supertest';

process.env.NODE_ENV = 'test';
process.env.DATABASE_URL = 'postgresql://postgres:postgres@localhost:5432/tomato_test';
process.env.REDIS_URL = 'redis://localhost:6379';
process.env.JWT_SECRET = 'test-jwt-secret-key-at-least-16-chars';
process.env.WEBHOOK_SECRET = 'whsec_aiopen_r2_test';
process.env.ENABLE_EVAL_ROUTES = 'true';
process.env.RIDER_OFFLINE_TTL_SEC = '60';
process.env.OFFER_TIMEOUT_MS = '30000';

/**
 * Shared in-memory Redis + Pub/Sub hub connecting `redis.publish(...)` directly
 * to `redisSub.on('message', ...)` so SSE streaming exercises the real hub code.
 */
function createFakeRedisWithPubSub() {
  const geo = new Map();
  const kv = new Map();
  const sets = new Map();
  const subscribedChannels = new Set();
  const subEmitter = new EventEmitter();

  function reset() {
    geo.clear();
    kv.clear();
    sets.clear();
    subscribedChannels.clear();
  }

  function getLiveKey(key) {
    const entry = kv.get(key);
    if (!entry) return null;
    if (entry.expiresAt !== null && Date.now() >= entry.expiresAt) {
      kv.delete(key);
      return null;
    }
    return entry.value;
  }

  function emitPublish(channel, message) {
    if (subscribedChannels.has(channel)) {
      queueMicrotask(() => {
        subEmitter.emit('message', channel, String(message));
      });
    }
    return 1;
  }

  function pipeline() {
    const ops = [];
    const api = {
      geoadd: (...args) => {
        ops.push(['geoadd', args]);
        return api;
      },
      set: (...args) => {
        ops.push(['set', args]);
        return api;
      },
      publish: (...args) => {
        ops.push(['publish', args]);
        return api;
      },
      async exec() {
        return ops.map(([name, args]) => {
          if (name === 'geoadd') {
            const [, lng, lat, member] = args;
            geo.set(member, { lng: Number(lng), lat: Number(lat) });
            return [null, 1];
          }
          if (name === 'set') {
            const [key, value, exFlag, ttlSec] = args;
            const expiresAt =
              exFlag && String(exFlag).toUpperCase() === 'EX'
                ? Date.now() + Number(ttlSec) * 1_000
                : null;
            kv.set(key, { value: String(value), expiresAt });
            return [null, 'OK'];
          }
          if (name === 'publish') {
            return [null, emitPublish(args[0], args[1])];
          }
          return [null, null];
        });
      },
    };
    return api;
  }

  const redis = {
    status: 'ready',
    on: vi.fn(),
    disconnect: vi.fn(),
    quit: vi.fn().mockResolvedValue('OK'),
    ping: vi.fn().mockResolvedValue('PONG'),
    pipeline,
    async get(key) {
      return getLiveKey(key);
    },
    async geopos(_key, member) {
      const coords = geo.get(member);
      if (!coords) return [null];
      return [[String(coords.lng), String(coords.lat)]];
    },
    async sadd(key, member) {
      if (!sets.has(key)) sets.set(key, new Set());
      sets.get(key).add(member);
      return 1;
    },
    async srem(key, member) {
      sets.get(key)?.delete(member);
      return 1;
    },
    async smembers(key) {
      return [...(sets.get(key) ?? [])];
    },
    async publish(channel, message) {
      return emitPublish(channel, message);
    },
  };

  const redisSub = {
    status: 'ready',
    on: (event, fn) => subEmitter.on(event, fn),
    disconnect: vi.fn(),
    quit: vi.fn().mockResolvedValue('OK'),
    async subscribe(...channels) {
      for (const ch of channels) subscribedChannels.add(ch);
      return subscribedChannels.size;
    },
    async unsubscribe(...channels) {
      for (const ch of channels) subscribedChannels.delete(ch);
      return subscribedChannels.size;
    },
  };

  return { geo, kv, sets, subscribedChannels, reset, redis, redisSub };
}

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

  function clone(val) {
    return val === undefined ? undefined : structuredClone(val);
  }

  function runSql(rawSql, params = []) {
    const sql = rawSql.replace(/\s+/g, ' ').trim();
    const nowIso = new Date().toISOString();

    if (sql === 'SELECT id, lat, lng FROM restaurants WHERE id = $1') {
      const rest = state.restaurants.get(params[0]);
      return { rows: rest ? [clone(rest)] : [] };
    }

    if (
      sql ===
      'SELECT request_hash, response_body FROM idempotency_keys WHERE key = $1 AND user_id = $2'
    ) {
      const rec = state.idempotencyKeys.get(`${params[0]}::${params[1]}`);
      return {
        rows: rec ? [{ request_hash: rec.request_hash, response_body: clone(rec.response_body) }] : [],
      };
    }

    if (sql.startsWith('SELECT o.*, r.lat AS restaurant_lat, r.lng AS restaurant_lng FROM orders o')) {
      const order = state.orders.get(params[0]);
      if (!order) return { rows: [] };
      const rest = state.restaurants.get(order.restaurant_id);
      if (!rest) return { rows: [] };
      return {
        rows: [{ ...clone(order), restaurant_lat: rest.lat, restaurant_lng: rest.lng }],
      };
    }

    if (sql === 'SELECT * FROM orders WHERE id = $1' || sql === 'SELECT * FROM orders WHERE id = $1 FOR UPDATE') {
      const order = state.orders.get(params[0]);
      return { rows: order ? [clone(order)] : [] };
    }

    if (sql === 'SELECT id FROM orders WHERE customer_id = $1 ORDER BY created_at DESC LIMIT 1') {
      const matches = [...state.orders.values()]
        .filter((o) => o.customer_id === params[0])
        .sort((a, b) => b.created_at.localeCompare(a.created_at));
      return { rows: matches.length > 0 ? [{ id: matches[0].id }] : [] };
    }

    if (sql === 'SELECT id FROM users WHERE id = $1 FOR UPDATE' || sql === 'SELECT * FROM users WHERE id = $1 FOR UPDATE') {
      const user = state.users.get(params[0]);
      return { rows: user ? [clone(user)] : [] };
    }

    if (sql === 'SELECT id, order_id, rider_id FROM dispatch_offers WHERE id = $1') {
      const offer = state.dispatchOffers.get(params[0]);
      return { rows: offer ? [clone(offer)] : [] };
    }

    if (sql.includes('AS is_expired FROM dispatch_offers WHERE id = $1 FOR UPDATE')) {
      const offer = state.dispatchOffers.get(params[0]);
      if (!offer) return { rows: [] };
      return {
        rows: [{ ...clone(offer), is_expired: new Date(offer.expires_at).getTime() <= Date.now() }],
      };
    }

    if (sql.startsWith('SELECT id, from_status, to_status, actor_id, metadata, created_at FROM order_events')) {
      const rows = state.orderEvents
        .filter((e) => e.order_id === params[0])
        .sort((a, b) => a.created_at.localeCompare(b.created_at));
      return { rows: clone(rows) };
    }

    if (sql.startsWith('SELECT metadata, created_at FROM order_events')) {
      const rows = state.orderEvents
        .filter((e) => e.order_id === params[0])
        .sort((a, b) => a.created_at.localeCompare(b.created_at))
        .map(({ metadata, created_at }) => ({ metadata: clone(metadata), created_at }));
      return { rows };
    }

    if (sql.startsWith('SELECT status, COUNT(*)::int AS count FROM dispatch_offers')) {
      const counts = new Map();
      for (const offer of state.dispatchOffers.values()) {
        if (offer.order_id === params[0]) {
          counts.set(offer.status, (counts.get(offer.status) ?? 0) + 1);
        }
      }
      return { rows: [...counts.entries()].map(([status, count]) => ({ status, count })) };
    }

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
          created_at: nowIso,
        };
        state.users.set(id, user);
        rows.push({ id, capacity: user.capacity });
      }
      return { rows };
    }

    if (sql.startsWith('INSERT INTO restaurants (id, lat, lng) VALUES')) {
      for (let i = 0; i < params.length; i += 3) {
        state.restaurants.set(params[i], { id: params[i], lat: params[i + 1], lng: params[i + 2] });
      }
      return { rows: [] };
    }

    if (sql.startsWith('INSERT INTO orders (')) {
      const order = {
        id: crypto.randomUUID(),
        customer_id: params[0],
        restaurant_id: params[1],
        rider_id: null,
        status: params[2],
        payment_status: params[3],
        total: Number(params[4]).toFixed(2),
        items: JSON.parse(params[5]),
        delivery_lat: params[6],
        delivery_lng: params[7],
        created_at: nowIso,
        updated_at: nowIso,
        accepted_at: null,
        ready_at: null,
        picked_up_at: null,
        delivered_at: null,
        cancelled_at: null,
      };
      state.orders.set(order.id, order);
      return { rows: [clone(order)] };
    }

    if (sql.startsWith('INSERT INTO idempotency_keys (')) {
      const pk = `${params[0]}::${params[1]}`;
      state.idempotencyKeys.set(pk, {
        key: params[0],
        user_id: params[1],
        request_hash: params[2],
        status_code: params[3],
        response_body: JSON.parse(params[4]),
        created_at: nowIso,
      });
      return { rows: [] };
    }

    if (sql.startsWith('INSERT INTO processed_webhooks (')) {
      const eventId = params[0];
      if (state.processedWebhooks.has(eventId)) return { rows: [] };
      state.processedWebhooks.set(eventId, { event_id: eventId, event_type: params[1], processed_at: nowIso });
      return { rows: [{ event_id: eventId }] };
    }

    if (sql.startsWith('INSERT INTO order_events (')) {
      const isNullFrom = sql.includes('VALUES ($1, NULL, $2, $3, $4::jsonb)');
      const isNullActor = sql.includes('VALUES ($1, $2, $3, NULL, $4::jsonb)');
      const isReadyReady = sql.includes("VALUES ($1, 'READY', 'READY', $2, $3::jsonb)");

      let event;
      if (isNullFrom) {
        event = {
          id: state.nextEventId++,
          order_id: params[0],
          from_status: null,
          to_status: params[1],
          actor_id: params[2],
          metadata: JSON.parse(params[3]),
          created_at: nowIso,
        };
      } else if (isNullActor) {
        event = {
          id: state.nextEventId++,
          order_id: params[0],
          from_status: params[1],
          to_status: params[2],
          actor_id: null,
          metadata: JSON.parse(params[3]),
          created_at: nowIso,
        };
      } else if (isReadyReady) {
        event = {
          id: state.nextEventId++,
          order_id: params[0],
          from_status: 'READY',
          to_status: 'READY',
          actor_id: params[1],
          metadata: JSON.parse(params[2]),
          created_at: nowIso,
        };
      } else {
        event = {
          id: state.nextEventId++,
          order_id: params[0],
          from_status: params[1],
          to_status: params[2],
          actor_id: params[3],
          metadata: JSON.parse(params[4]),
          created_at: nowIso,
        };
      }
      state.orderEvents.push(event);
      return { rows: [clone(event)] };
    }

    if (sql === "UPDATE dispatch_offers SET status = 'ACCEPTED' WHERE id = $1") {
      const offer = state.dispatchOffers.get(params[0]);
      if (offer) offer.status = 'ACCEPTED';
      return { rows: [] };
    }

    if (sql === "UPDATE dispatch_offers SET status = 'CANCELLED' WHERE order_id = $1 AND id <> $2 AND status = 'PENDING'") {
      for (const offer of state.dispatchOffers.values()) {
        if (offer.order_id === params[0] && offer.id !== params[1] && offer.status === 'PENDING') {
          offer.status = 'CANCELLED';
        }
      }
      return { rows: [] };
    }

    if (sql === 'UPDATE users SET active_order_count = active_order_count + 1 WHERE id = $1') {
      const user = state.users.get(params[0]);
      if (user) user.active_order_count += 1;
      return { rows: [] };
    }

    if (sql === 'UPDATE users SET active_order_count = GREATEST(active_order_count - 1, 0) WHERE id = $1') {
      const user = state.users.get(params[0]);
      if (user) user.active_order_count = Math.max(user.active_order_count - 1, 0);
      return { rows: [] };
    }

    if (sql.startsWith('UPDATE orders SET ')) {
      if (sql.includes('rider_id = $1, updated_at = NOW() WHERE id = $2 RETURNING *')) {
        const order = state.orders.get(params[1]);
        order.rider_id = params[0];
        order.updated_at = nowIso;
        return { rows: [clone(order)] };
      }

      const order = state.orders.get(params[0]);
      order.updated_at = nowIso;
      if (sql.includes("payment_status = 'PAID', status = $2")) {
        order.payment_status = 'PAID';
        order.status = params[1];
        order.accepted_at = order.accepted_at ?? nowIso;
      } else if (sql.includes('status = $2')) {
        order.status = params[1];
        if (sql.includes('ready_at = NOW()')) order.ready_at = nowIso;
        if (sql.includes('picked_up_at = NOW()')) order.picked_up_at = nowIso;
        if (sql.includes('delivered_at = NOW()')) order.delivered_at = nowIso;
        if (sql.includes('cancelled_at = NOW()')) order.cancelled_at = nowIso;
      }
      return { rows: [clone(order)] };
    }

    throw new Error(`Unsupported SQL in Day 4 fake DB: ${sql}`);
  }

  return {
    state,
    reset,
    query: async (sql, params) => runSql(sql, params),
    withTransaction: async (cb) => cb({ query: async (sql, params) => runSql(sql, params) }),
  };
}

const fakeRedis = createFakeRedisWithPubSub();
const fakeDb = createFakeDatabase();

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
  redis: fakeRedis.redis,
  redisSub: fakeRedis.redisSub,
  bullConnection: { on: vi.fn(), status: 'wait', disconnect: vi.fn() },
  createBullConnection: vi.fn(),
  connectRedis: vi.fn(),
  closeRedis: vi.fn(),
}));

vi.mock('../src/modules/dispatch/dispatch.queue.js', () => ({
  DISPATCH_QUEUE_NAME: 'tomato-dispatch',
  DISPATCH_JOBS: { DISPATCH_ORDER: 'dispatch-order', EXPIRE_OFFER: 'expire-offer' },
  getDispatchQueue: vi.fn(),
  enqueueDispatch: vi.fn().mockResolvedValue({ id: 'job-1' }),
  scheduleOfferExpiry: vi.fn().mockResolvedValue({ id: 'exp-1' }),
  closeDispatchQueue: vi.fn(),
}));

const { default: app } = await import('../src/app.js');
const { computeWebhookHmac } = await import('../src/utils/hash.js');
const { computeOrderEta } = await import('../src/utils/geo.js');
const { closeTrackingHub } = await import('../src/modules/tracking/tracking.service.js');
const { setLlmClientFactory, resetLlmClientFactory } = await import(
  '../src/modules/support/support.service.js'
);

function signWebhook(rawBody) {
  const ts = Math.floor(Date.now() / 1000);
  const sig = computeWebhookHmac(process.env.WEBHOOK_SECRET, ts, rawBody);
  return `t=${ts},v1=${sig}`;
}

async function seedActors() {
  const res = await request(app)
    .post('/api/eval/actors')
    .send({
      riders: 1,
      restaurants: 1,
      customers: 2,
      near: { lat: 12.9716, lng: 77.5946 },
      rider_capacity: 2,
    });
  expect(res.status).toBe(201);
  return res.body;
}

async function createOrderAndPay({ customer, restaurant, deliveryLat, deliveryLng, key }) {
  const createRes = await request(app)
    .post('/api/orders')
    .set('Authorization', `Bearer ${customer.token}`)
    .set('Idempotency-Key', key)
    .send({
      restaurant_id: restaurant.id,
      total: 32,
      delivery_lat: deliveryLat,
      delivery_lng: deliveryLng,
    });
  expect(createRes.status).toBe(201);
  const orderId = createRes.body.id;

  const payBody = JSON.stringify({
    id: `evt-${key}`,
    type: 'payment.succeeded',
    data: { order_id: orderId, amount: 32 },
  });
  const payRes = await request(app)
    .post('/api/payments/webhook')
    .set('Content-Type', 'application/json')
    .set('X-Signature', signWebhook(payBody))
    .send(payBody);
  expect(payRes.status).toBe(200);
  return orderId;
}

/**
 * Connect to an SSE endpoint over real HTTP, parsing `data: <JSON>\n\n` frames.
 */
function openSseClient(port, path) {
  const events = [];
  const waiters = [];
  let buffer = '';
  let ended = false;
  let endResolve;
  const endedPromise = new Promise((resolve) => {
    endResolve = resolve;
  });

  let headersResolve;
  let headersReject;
  const headersPromise = new Promise((resolve, reject) => {
    headersResolve = resolve;
    headersReject = reject;
  });

  const req = http.get(
    { host: '127.0.0.1', port, path },
    (res) => {
      headersResolve({ statusCode: res.statusCode, headers: res.headers });
      res.setEncoding('utf8');
      res.on('data', (chunk) => {
        buffer += chunk;
        const frames = buffer.split('\n\n');
        buffer = frames.pop() ?? '';
        for (const frame of frames) {
          const line = frame
            .split('\n')
            .find((l) => l.startsWith('data: '));
          if (!line) continue;
          const parsed = JSON.parse(line.slice('data: '.length));
          events.push(parsed);
          while (waiters.length > 0 && events.length >= waiters[0].count) {
            waiters.shift().resolve();
          }
        }
      });
      res.on('end', () => {
        ended = true;
        endResolve();
      });
    },
  );
  req.on('error', headersReject);

  async function waitForCount(count, timeoutMs = 3_000) {
    if (events.length >= count) return;
    await new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        reject(new Error(`Timed out waiting for ${count} SSE events (got ${events.length})`));
      }, timeoutMs);
      waiters.push({
        count,
        resolve: () => {
          clearTimeout(timer);
          resolve();
        },
      });
    });
  }

  return {
    events,
    headersPromise,
    waitForCount,
    waitForEnd: () => endedPromise,
    isEnded: () => ended,
    close: () => req.destroy(),
  };
}

describe('Day 4: Realtime SSE Tracking (M5) & Grounded AI Support (M7)', () => {
  let server;
  let port;

  beforeAll(async () => {
    server = app.listen(0, '127.0.0.1');
    await new Promise((resolve) => server.once('listening', resolve));
    port = server.address().port;
  });

  afterAll(async () => {
    await closeTrackingHub();
    if (server) {
      await new Promise((resolve, reject) => server.close((err) => (err ? reject(err) : resolve())));
    }
  });

  beforeEach(() => {
    fakeRedis.reset();
    fakeDb.reset();
  });

  afterEach(() => {
    resetLlmClientFactory();
  });

  it('computes deterministic Haversine ETA across statuses without NaN/Infinity', () => {
    const rest = { lat: 12.9716, lng: 77.5946 };

    expect(computeOrderEta({ order: { status: 'DELIVERED' }, restaurant: rest })).toEqual({
      eta_seconds: 0,
      distance_km: 0,
    });
    expect(computeOrderEta({ order: { status: 'CANCELLED' }, restaurant: rest })).toEqual({
      eta_seconds: 0,
      distance_km: 0,
    });

    // PICKED_UP < 50m away skips the 60s minimum floor.
    const arrived = computeOrderEta({
      order: { status: 'PICKED_UP', delivery_lat: 12.9716, delivery_lng: 77.5946 },
      restaurant: rest,
      riderLocation: { lat: 12.9717, lng: 77.5946 },
    });
    expect(arrived.eta_seconds).toBeLessThan(60);

    // PICKED_UP > 50m away enforces >= 60s floor.
    const nearby = computeOrderEta({
      order: { status: 'PICKED_UP', delivery_lat: 12.9722, delivery_lng: 77.5946 },
      restaurant: rest,
      riderLocation: { lat: 12.9716, lng: 77.5946 },
    });
    expect(nearby.eta_seconds).toBeGreaterThanOrEqual(60);
    expect(Number.isFinite(nearby.distance_km)).toBe(true);
  });

  it('M5: streams snapshot, strictly decreasing location ETAs, and closes on DELIVERED', async () => {
    const actors = await seedActors();
    const [customer] = actors.customers;
    const restaurant = actors.restaurants[0];
    const rider = actors.riders[0];

    const deliveryLat = 13.005;
    const deliveryLng = 77.5946;

    const orderId = await createOrderAndPay({
      customer,
      restaurant,
      deliveryLat,
      deliveryLng,
      key: 'sse-track-key',
    });

    await request(app)
      .post(`/api/orders/${orderId}/status`)
      .set('Authorization', `Bearer ${restaurant.token}`)
      .send({ status: 'READY' });

    // Rider pings starting ~3.7km south of delivery.
    await request(app)
      .post(`/api/riders/${rider.id}/location`)
      .set('Authorization', `Bearer ${rider.token}`)
      .send({ lat: 12.9716, lng: 77.5946 });

    // Seed offer and accept via real endpoint (populates rider:active_orders + publishes assignment).
    const offerId = crypto.randomUUID();
    fakeDb.state.dispatchOffers.set(offerId, {
      id: offerId,
      order_id: orderId,
      rider_id: rider.id,
      status: 'PENDING',
      expires_at: new Date(Date.now() + 30_000).toISOString(),
      created_at: new Date().toISOString(),
    });
    const acceptRes = await request(app)
      .post(`/api/riders/${rider.id}/offers/${offerId}/accept`)
      .set('Authorization', `Bearer ${rider.token}`);
    expect(acceptRes.status).toBe(200);

    await request(app)
      .post(`/api/orders/${orderId}/status`)
      .set('Authorization', `Bearer ${rider.token}`)
      .send({ status: 'PICKED_UP' });

    // Open SSE stream via ?token=<jwt> query auth (EventSource compatible).
    const sse = openSseClient(
      port,
      `/api/orders/${orderId}/track?token=${encodeURIComponent(customer.token)}`,
    );

    const { statusCode, headers } = await sse.headersPromise;
    expect(statusCode).toBe(200);
    expect(headers['content-type']).toContain('text/event-stream');
    expect(headers['cache-control']).toBe('no-cache, no-transform');
    expect(headers['x-accel-buffering']).toBe('no');

    // Immediate snapshot with PICKED_UP and positive ETA.
    await sse.waitForCount(1);
    const snapshot = sse.events[0];
    expect(snapshot.type).toBe('snapshot');
    expect(snapshot.status).toBe('PICKED_UP');
    expect(snapshot.eta_seconds).toBeGreaterThan(0);

    // Ping 1: rider moves closer (~2.1km away).
    await request(app)
      .post(`/api/riders/${rider.id}/location`)
      .set('Authorization', `Bearer ${rider.token}`)
      .send({ lat: 12.986, lng: 77.5946 });
    await sse.waitForCount(2);
    const loc1 = sse.events[1];
    expect(loc1.type).toBe('location');
    expect(loc1.eta_seconds).toBeLessThan(snapshot.eta_seconds);

    // Ping 2: rider moves even closer (~0.6km away).
    await request(app)
      .post(`/api/riders/${rider.id}/location`)
      .set('Authorization', `Bearer ${rider.token}`)
      .send({ lat: 12.999, lng: 77.5946 });
    await sse.waitForCount(3);
    const loc2 = sse.events[2];
    expect(loc2.type).toBe('location');
    expect(loc2.eta_seconds).toBeLessThan(loc1.eta_seconds);

    // Mark DELIVERED -> final SSE event has eta_seconds: 0 and closes the stream.
    await request(app)
      .post(`/api/orders/${orderId}/status`)
      .set('Authorization', `Bearer ${rider.token}`)
      .send({ status: 'DELIVERED' });
    await sse.waitForCount(4);
    const delivered = sse.events[3];
    expect(delivered.status).toBe('DELIVERED');
    expect(delivered.eta_seconds).toBe(0);

    await sse.waitForEnd();
    expect(sse.isEnded()).toBe(true);
  });

  it('M5: rejects another customer tracking an order with 403', async () => {
    const actors = await seedActors();
    const [owner, intruder] = actors.customers;
    const restaurant = actors.restaurants[0];

    const orderId = await createOrderAndPay({
      customer: owner,
      restaurant,
      deliveryLat: 12.98,
      deliveryLng: 77.6,
      key: 'sse-auth-key',
    });

    const res = await request(app)
      .get(`/api/orders/${orderId}/track`)
      .set('Authorization', `Bearer ${intruder.token}`);
    expect(res.status).toBe(403);
    expect(res.body.error.code).toBe('FORBIDDEN');
  });

  it('M7: executes real LLM tool-calling loop, returns grounded status, and classifies ops delays accurately', async () => {
    const actors = await seedActors();
    const [owner, intruder] = actors.customers;
    const restaurant = actors.restaurants[0];

    const orderId = await createOrderAndPay({
      customer: owner,
      restaurant,
      deliveryLat: 12.985,
      deliveryLng: 77.605,
      key: 'ai-support-key',
    });

    // Mock OpenAI client performing a real multi-round tool-call exchange.
    let callCount = 0;
    setLlmClientFactory(() => ({
      chat: {
        completions: {
          create: async ({ messages }) => {
            callCount += 1;
            if (callCount === 1) {
              return {
                choices: [
                  {
                    message: {
                      role: 'assistant',
                      content: null,
                      tool_calls: [
                        {
                          id: 'tc_1',
                          type: 'function',
                          function: {
                            name: 'get_order_details',
                            arguments: JSON.stringify({ order_id: orderId }),
                          },
                        },
                        {
                          id: 'tc_2',
                          type: 'function',
                          function: {
                            name: 'get_live_rider_eta',
                            arguments: JSON.stringify({ order_id: orderId }),
                          },
                        },
                        {
                          id: 'tc_3',
                          type: 'function',
                          function: {
                            name: 'classify_order_delay',
                            arguments: JSON.stringify({ order_id: orderId }),
                          },
                        },
                      ],
                    },
                  },
                ],
              };
            }

            // Round 2: derive final text strictly from tool output message.
            const detailsMsg = messages.find((m) => m.role === 'tool' && m.tool_call_id === 'tc_1');
            const delayMsg = messages.find((m) => m.role === 'tool' && m.tool_call_id === 'tc_3');
            const details = JSON.parse(detailsMsg.content);
            const delay = JSON.parse(delayMsg.content);
            return {
              choices: [
                {
                  message: {
                    role: 'assistant',
                    content: `Your order is currently ${details.status}. Delay classification: ${delay.delay_reason}.`,
                  },
                },
              ],
            };
          },
        },
      },
    }));

    // 1. Fresh ACCEPTED order -> ON_TIME
    const ask1 = await request(app)
      .post('/api/support/ask')
      .set('Authorization', `Bearer ${owner.token}`)
      .send({ order_id: orderId, question: 'Where is my order?' });
    expect(ask1.status).toBe(200);
    expect(ask1.body.status).toBe('ACCEPTED');
    expect(ask1.body.delay_reason).toBe('ON_TIME');
    expect(ask1.body.is_delayed).toBe(false);
    expect(ask1.body.answer).toContain('ACCEPTED');
    expect(ask1.body.tools_used).toEqual([
      'get_order_details',
      'get_live_rider_eta',
      'classify_order_delay',
    ]);

    // 2. Backdate accepted_at by 20 minutes -> RESTAURANT_PREP_DELAY
    fakeDb.state.orders.get(orderId).accepted_at = new Date(
      Date.now() - 20 * 60_000,
    ).toISOString();
    callCount = 0;
    const askPrepDelay = await request(app)
      .post('/api/support/ask')
      .set('Authorization', `Bearer ${owner.token}`)
      .send({ order_id: orderId, message: 'Why is it taking so long?' });
    expect(askPrepDelay.status).toBe(200);
    expect(askPrepDelay.body.delay_reason).toBe('RESTAURANT_PREP_DELAY');
    expect(askPrepDelay.body.is_delayed).toBe(true);

    // 3. Transition to READY with rider_id = null and backdate ready_at by 10 minutes -> DISPATCH_NO_RIDER_AVAILABLE
    await request(app)
      .post(`/api/orders/${orderId}/status`)
      .set('Authorization', `Bearer ${restaurant.token}`)
      .send({ status: 'READY' });
    fakeDb.state.orders.get(orderId).ready_at = new Date(
      Date.now() - 10 * 60_000,
    ).toISOString();
    callCount = 0;
    const askNoRider = await request(app)
      .post('/api/support/ask')
      .set('Authorization', `Bearer ${owner.token}`)
      .send({ order_id: orderId, question: 'Why is my order late?' });
    expect(askNoRider.status).toBe(200);
    expect(askNoRider.body.status).toBe('READY');
    expect(askNoRider.body.delay_reason).toBe('DISPATCH_NO_RIDER_AVAILABLE');
    expect(askNoRider.body.is_delayed).toBe(true);

    // 4. LLM failure falls back cleanly with grounded data (never 500).
    setLlmClientFactory(() => ({
      chat: {
        completions: {
          create: async () => {
            throw new Error('Upstream LLM unreachable');
          },
        },
      },
    }));
    const askFallback = await request(app)
      .post('/api/support/ask')
      .set('Authorization', `Bearer ${owner.token}`)
      .send({ order_id: orderId, question: 'Where is my order?' });
    expect(askFallback.status).toBe(200);
    expect(askFallback.body.used_fallback).toBe(true);
    expect(askFallback.body.status).toBe('READY');
    expect(askFallback.body.delay_reason).toBe('DISPATCH_NO_RIDER_AVAILABLE');
    expect(askFallback.body.answer).toContain('READY');

    // 5. Another customer asking about this order is rejected with 403.
    const askForbidden = await request(app)
      .post('/api/support/ask')
      .set('Authorization', `Bearer ${intruder.token}`)
      .send({ order_id: orderId, question: 'Where is this order?' });
    expect(askForbidden.status).toBe(403);
    expect(askForbidden.body.error.code).toBe('FORBIDDEN');
  });
});
