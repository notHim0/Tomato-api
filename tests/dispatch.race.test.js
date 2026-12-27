import crypto from 'node:crypto';
import { afterAll, beforeAll, beforeEach, describe, expect, it, vi } from 'vitest';
import request from 'supertest';

process.env.NODE_ENV = 'test';
process.env.DATABASE_URL = 'postgresql://postgres:postgres@localhost:5432/tomato_test';
process.env.REDIS_URL = 'redis://localhost:6379';
process.env.JWT_SECRET = 'test-jwt-secret-key-at-least-16-chars';
process.env.WEBHOOK_SECRET = 'whsec_aiopen_r2_test';
process.env.ENABLE_EVAL_ROUTES = 'true';
process.env.RIDER_OFFLINE_TTL_SEC = '60';
process.env.OFFER_TIMEOUT_MS = '300';

const EARTH_RADIUS_KM = 6371;
function haversineKm(lat1, lng1, lat2, lng2) {
  const toRad = (deg) => (deg * Math.PI) / 180;
  const dLat = toRad(lat2 - lat1);
  const dLng = toRad(lng2 - lng1);
  const a =
    Math.sin(dLat / 2) ** 2 +
    Math.cos(toRad(lat1)) * Math.cos(toRad(lat2)) * Math.sin(dLng / 2) ** 2;
  return 2 * EARTH_RADIUS_KM * Math.atan2(Math.sqrt(a), Math.sqrt(1 - a));
}

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function createFakeRedis() {
  const geo = new Map();
  const kv = new Map();
  const sets = new Map();

  function reset() {
    geo.clear();
    kv.clear();
    sets.clear();
  }

  function getLive(key) {
    const entry = kv.get(key);
    if (!entry) return null;
    if (entry.expiresAt !== null && Date.now() >= entry.expiresAt) {
      kv.delete(key);
      return null;
    }
    return entry.value;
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
      mget: (...args) => {
        ops.push(['mget', args]);
        return api;
      },
      publish: (...args) => {
        ops.push(['publish', args]);
        return api;
      },
      async exec() {
        return ops.map(([name, args]) => {
          if (name === 'geoadd') {
            geo.set(args[3], { lng: Number(args[1]), lat: Number(args[2]) });
            return [null, 1];
          }
          if (name === 'set') {
            const [key, value, exFlag, ttl] = args;
            const expiresAt =
              exFlag && String(exFlag).toUpperCase() === 'EX'
                ? Date.now() + Number(ttl) * 1_000
                : null;
            kv.set(key, { value: String(value), expiresAt });
            return [null, 'OK'];
          }
          if (name === 'mget') {
            return [null, args.map((k) => getLive(k))];
          }
          if (name === 'publish') {
            return [null, 1];
          }
          return [null, null];
        });
      },
    };
    return api;
  }

  return {
    reset,
    client: {
      status: 'ready',
      on: vi.fn(),
      disconnect: vi.fn(),
      quit: vi.fn().mockResolvedValue('OK'),
      ping: vi.fn().mockResolvedValue('PONG'),
      pipeline,
      async get(key) {
        return getLive(key);
      },
      async geopos(_key, member) {
        const c = geo.get(member);
        return c ? [[String(c.lng), String(c.lat)]] : [null];
      },
      async geosearch(_key, _mode, lng, lat, _byRadius, radiusKm, _unit, _order, _countKw, limit) {
        const rows = [];
        for (const [member, coords] of geo.entries()) {
          const dist = haversineKm(Number(lat), Number(lng), coords.lat, coords.lng);
          if (dist <= Number(radiusKm)) {
            rows.push([member, dist.toFixed(4), dist]);
          }
        }
        rows.sort((a, b) => a[2] - b[2]);
        return rows.slice(0, Number(limit)).map(([member, distStr]) => [member, distStr]);
      },
      async zrem(_key, ...members) {
        let removed = 0;
        for (const m of members) {
          if (geo.delete(m)) removed += 1;
        }
        return removed;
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
      async publish() {
        return 1;
      },
      async scan(_cursor, _matchKw, pattern) {
        const prefix = String(pattern || '').replace('*', '');
        const keys = [];
        for (const key of kv.keys()) {
          if (key.startsWith(prefix) && getLive(key) !== null) {
            keys.push(key);
          }
        }
        return ['0', keys];
      },
    },
  };
}

const bullBus = {
  workers: new Map(),
  timers: new Set(),
  seenJobIds: new Set(),
  reset() {
    for (const timer of this.timers) clearTimeout(timer);
    this.timers.clear();
    this.seenJobIds.clear();
  },
};

vi.mock('bullmq', () => {
  class MockQueue {
    constructor(name) {
      this.name = name;
    }

    async add(jobName, data, opts = {}) {
      if (opts.jobId && bullBus.seenJobIds.has(opts.jobId)) {
        return { id: opts.jobId, name: jobName, data };
      }
      if (opts.jobId) bullBus.seenJobIds.add(opts.jobId);

      const delay = Math.max(0, Number(opts.delay ?? 0));
      const job = { id: opts.jobId ?? crypto.randomUUID(), name: jobName, data };
      const timer = setTimeout(async () => {
        bullBus.timers.delete(timer);
        const worker = bullBus.workers.get(this.name);
        if (!worker) return;
        try {
          await worker.processor(job);
        } catch (err) {
          worker.emit('failed', job, err);
        }
      }, delay);
      bullBus.timers.add(timer);
      return job;
    }

    async close() {
      for (const timer of bullBus.timers) clearTimeout(timer);
      bullBus.timers.clear();
    }
  }

  class MockWorker {
    constructor(name, processor) {
      this.name = name;
      this.processor = processor;
      this.handlers = new Map();
      bullBus.workers.set(name, this);
    }

    on(event, fn) {
      this.handlers.set(event, fn);
      return this;
    }

    emit(event, ...args) {
      this.handlers.get(event)?.(...args);
    }

    async close() {
      bullBus.workers.delete(this.name);
      for (const timer of bullBus.timers) clearTimeout(timer);
      bullBus.timers.clear();
    }
  }

  return { Queue: MockQueue, Worker: MockWorker };
});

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
    capacityViolations: 0,
    doubleAssignments: 0,
  };

  let txChain = Promise.resolve();

  function reset() {
    state.users.clear();
    state.restaurants.clear();
    state.orders.clear();
    state.idempotencyKeys.clear();
    state.dispatchOffers.clear();
    state.processedWebhooks.clear();
    state.orderEvents.length = 0;
    state.nextEventId = 1;
    state.capacityViolations = 0;
    state.doubleAssignments = 0;
  }

  function clone(v) {
    return v === undefined ? undefined : structuredClone(v);
  }

  function pgError(code, msg) {
    const err = new Error(msg);
    err.code = code;
    return err;
  }

  function runSql(target, rawSql, params = []) {
    const sql = rawSql.replace(/\s+/g, ' ').trim();
    const nowMs = Date.now();
    const nowIso = new Date(nowMs).toISOString();

    if (sql === 'SELECT id, lat, lng FROM restaurants WHERE id = $1') {
      const rest = target.restaurants.get(params[0]);
      return { rows: rest ? [clone(rest)] : [] };
    }

    if (
      sql ===
      'SELECT request_hash, response_body FROM idempotency_keys WHERE key = $1 AND user_id = $2'
    ) {
      const rec = target.idempotencyKeys.get(`${params[0]}::${params[1]}`);
      return {
        rows: rec ? [{ request_hash: rec.request_hash, response_body: clone(rec.response_body) }] : [],
      };
    }

    if (sql.startsWith('SELECT COUNT(*)::int AS active_demand FROM orders')) {
      const cutoff = nowMs - 10 * 60_000;
      let count = 0;
      for (const order of target.orders.values()) {
        if (
          (order.status === 'READY' && order.rider_id === null) ||
          new Date(order.created_at).getTime() >= cutoff
        ) {
          count += 1;
        }
      }
      return { rows: [{ active_demand: count }] };
    }

    if (sql.startsWith('SELECT o.id, o.status, o.rider_id,') && sql.includes('r.lat AS restaurant_lat')) {
      const order = target.orders.get(params[0]);
      if (!order) return { rows: [] };
      const rest = target.restaurants.get(order.restaurant_id);
      if (!rest) return { rows: [] };
      return {
        rows: [
          {
            id: order.id,
            status: order.status,
            rider_id: order.rider_id,
            delivery_lat: order.delivery_lat,
            delivery_lng: order.delivery_lng,
            restaurant_lat: rest.lat,
            restaurant_lng: rest.lng,
          },
        ],
      };
    }

    if (sql.startsWith('SELECT id, rider_id, delivery_lat, delivery_lng FROM orders WHERE rider_id = ANY')) {
      const set = new Set(params[0] ?? []);
      const rows = [];
      for (const order of target.orders.values()) {
        if (order.rider_id && set.has(order.rider_id) && (order.status === 'READY' || order.status === 'PICKED_UP')) {
          rows.push({
            id: order.id,
            rider_id: order.rider_id,
            delivery_lat: order.delivery_lat,
            delivery_lng: order.delivery_lng,
          });
        }
      }
      return { rows };
    }

    if (
      sql === 'SELECT * FROM orders WHERE id = $1' ||
      sql === 'SELECT * FROM orders WHERE id = $1 FOR UPDATE' ||
      sql === 'SELECT id, status, rider_id FROM orders WHERE id = $1' ||
      sql === 'SELECT id, status, rider_id FROM orders WHERE id = $1 FOR UPDATE'
    ) {
      const order = target.orders.get(params[0]);
      return { rows: order ? [clone(order)] : [] };
    }

    if (sql === 'SELECT * FROM users WHERE id = $1 FOR UPDATE' || sql === 'SELECT id FROM users WHERE id = $1 FOR UPDATE') {
      const user = target.users.get(params[0]);
      return { rows: user ? [clone(user)] : [] };
    }

    if (sql === 'SELECT id, order_id, rider_id FROM dispatch_offers WHERE id = $1') {
      const offer = target.dispatchOffers.get(params[0]);
      return { rows: offer ? [clone(offer)] : [] };
    }

    if (sql.includes('AS is_expired FROM dispatch_offers WHERE id = $1 FOR UPDATE')) {
      const offer = target.dispatchOffers.get(params[0]);
      if (!offer) return { rows: [] };
      return { rows: [{ ...clone(offer), is_expired: new Date(offer.expires_at).getTime() <= nowMs }] };
    }

    if (sql === "SELECT id FROM dispatch_offers WHERE order_id = $1 AND status = 'PENDING' AND expires_at > NOW() LIMIT 1") {
      for (const offer of target.dispatchOffers.values()) {
        if (offer.order_id === params[0] && offer.status === 'PENDING' && new Date(offer.expires_at).getTime() > nowMs) {
          return { rows: [{ id: offer.id }] };
        }
      }
      return { rows: [] };
    }

    if (sql.startsWith('SELECT id AS offer_id, order_id, expires_at FROM dispatch_offers')) {
      const rows = [];
      for (const offer of target.dispatchOffers.values()) {
        if (offer.rider_id === params[0] && offer.status === 'PENDING' && new Date(offer.expires_at).getTime() > nowMs) {
          rows.push({
            offer_id: offer.id,
            order_id: offer.order_id,
            expires_at: offer.expires_at,
          });
        }
      }
      return { rows };
    }

    if (sql === "SELECT DISTINCT rider_id FROM dispatch_offers WHERE order_id = $1 AND status IN ('EXPIRED', 'DECLINED')") {
      const ids = new Set();
      for (const offer of target.dispatchOffers.values()) {
        if (offer.order_id === params[0] && (offer.status === 'EXPIRED' || offer.status === 'DECLINED')) {
          ids.add(offer.rider_id);
        }
      }
      return { rows: [...ids].map((rider_id) => ({ rider_id })) };
    }

    if (sql.includes('JOIN unnest($1::uuid[]) WITH ORDINALITY AS c(id, ord)')) {
      const [candidateIds, orderId] = params;
      for (const candidateId of candidateIds) {
        const user = target.users.get(candidateId);
        if (!user || user.role !== 'rider') continue;
        let pendingCount = 0;
        let alreadyOffered = false;
        for (const offer of target.dispatchOffers.values()) {
          if (offer.rider_id === candidateId && offer.status === 'PENDING' && new Date(offer.expires_at).getTime() > nowMs) {
            pendingCount += 1;
          }
          if (
            offer.order_id === orderId &&
            offer.rider_id === candidateId &&
            (offer.status === 'PENDING' || offer.status === 'DECLINED' || offer.status === 'EXPIRED')
          ) {
            alreadyOffered = true;
          }
        }
        if (!alreadyOffered && user.active_order_count + pendingCount < user.capacity) {
          return { rows: [{ id: user.id }] };
        }
      }
      return { rows: [] };
    }

    if (sql.startsWith('INSERT INTO users (role, name, capacity, active_order_count) VALUES')) {
      const rows = [];
      for (let i = 0; i < params.length; i += 4) {
        const id = crypto.randomUUID();
        const user = { id, role: params[i], name: params[i + 1], capacity: params[i + 2], active_order_count: params[i + 3], created_at: nowIso };
        target.users.set(id, user);
        rows.push({ id, capacity: user.capacity });
      }
      return { rows };
    }

    if (sql.startsWith('INSERT INTO restaurants (id, lat, lng) VALUES')) {
      for (let i = 0; i < params.length; i += 3) {
        target.restaurants.set(params[i], { id: params[i], lat: params[i + 1], lng: params[i + 2] });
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
      target.orders.set(order.id, order);
      return { rows: [clone(order)] };
    }

    if (sql.startsWith('INSERT INTO idempotency_keys (')) {
      const pk = `${params[0]}::${params[1]}`;
      if (target.idempotencyKeys.has(pk)) throw pgError('23505', 'idempotency_keys_pkey');
      target.idempotencyKeys.set(pk, {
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
      if (target.processedWebhooks.has(params[0])) return { rows: [] };
      target.processedWebhooks.set(params[0], { event_id: params[0], event_type: params[1], processed_at: nowIso });
      return { rows: [{ event_id: params[0] }] };
    }

    if (sql.startsWith('INSERT INTO dispatch_offers (')) {
      const [orderId, riderId, ttlMs] = params;
      const offer = {
        id: crypto.randomUUID(),
        order_id: orderId,
        rider_id: riderId,
        status: 'PENDING',
        expires_at: new Date(nowMs + Number(ttlMs)).toISOString(),
        created_at: nowIso,
      };
      target.dispatchOffers.set(offer.id, offer);
      return { rows: [clone(offer)] };
    }

    if (sql.startsWith('INSERT INTO order_events (')) {
      const event = { id: target.nextEventId++, created_at: nowIso };
      target.orderEvents.push(event);
      return { rows: [event] };
    }

    if (sql === "UPDATE dispatch_offers SET status = 'EXPIRED' WHERE id = $1 AND status = 'PENDING' RETURNING id, order_id, rider_id") {
      const offer = target.dispatchOffers.get(params[0]);
      if (!offer || offer.status !== 'PENDING') return { rows: [] };
      offer.status = 'EXPIRED';
      return { rows: [{ id: offer.id, order_id: offer.order_id, rider_id: offer.rider_id }] };
    }

    if (sql === "UPDATE dispatch_offers SET status = 'EXPIRED' WHERE id = $1") {
      const offer = target.dispatchOffers.get(params[0]);
      if (offer) offer.status = 'EXPIRED';
      return { rows: [] };
    }

    if (sql === "UPDATE dispatch_offers SET status = 'CANCELLED' WHERE id = $1") {
      const offer = target.dispatchOffers.get(params[0]);
      if (offer) offer.status = 'CANCELLED';
      return { rows: [] };
    }

    if (sql === "UPDATE dispatch_offers SET status = 'ACCEPTED' WHERE id = $1") {
      const offer = target.dispatchOffers.get(params[0]);
      if (!offer) return { rows: [] };
      for (const other of target.dispatchOffers.values()) {
        if (other.id !== offer.id && other.order_id === offer.order_id && other.status === 'ACCEPTED') {
          target.doubleAssignments += 1;
          throw pgError('23505', 'idx_one_accepted_offer_per_order');
        }
      }
      offer.status = 'ACCEPTED';
      return { rows: [] };
    }

    if (sql === "UPDATE dispatch_offers SET status = 'CANCELLED' WHERE order_id = $1 AND id <> $2 AND status = 'PENDING'") {
      for (const offer of target.dispatchOffers.values()) {
        if (offer.order_id === params[0] && offer.id !== params[1] && offer.status === 'PENDING') {
          offer.status = 'CANCELLED';
        }
      }
      return { rows: [] };
    }

    if (sql === "UPDATE dispatch_offers SET status = 'CANCELLED' WHERE order_id = $1 AND status = 'PENDING'") {
      for (const offer of target.dispatchOffers.values()) {
        if (offer.order_id === params[0] && offer.status === 'PENDING') {
          offer.status = 'CANCELLED';
        }
      }
      return { rows: [] };
    }

    if (sql === 'UPDATE users SET active_order_count = active_order_count + 1 WHERE id = $1') {
      const user = target.users.get(params[0]);
      if (user) {
        if (user.active_order_count + 1 > user.capacity) {
          target.capacityViolations += 1;
          throw pgError('23514', 'valid_rider_capacity');
        }
        user.active_order_count += 1;
      }
      return { rows: [] };
    }

    if (sql === 'UPDATE users SET active_order_count = GREATEST(active_order_count - 1, 0) WHERE id = $1') {
      const user = target.users.get(params[0]);
      if (user) user.active_order_count = Math.max(user.active_order_count - 1, 0);
      return { rows: [] };
    }

    if (sql.startsWith('UPDATE orders SET ')) {
      if (sql.includes('rider_id = $1, updated_at = NOW() WHERE id = $2 RETURNING *')) {
        const order = target.orders.get(params[1]);
        order.rider_id = params[0];
        order.updated_at = nowIso;
        return { rows: [clone(order)] };
      }
      const order = target.orders.get(params[0]);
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

    throw new Error(`Unsupported SQL in G1 race test DB: ${sql}`);
  }

  async function withTransaction(cb) {
    let release;
    const prev = txChain;
    txChain = new Promise((resolve) => {
      release = resolve;
    });
    await prev;

    const staged = structuredClone(state);
    try {
      const result = await cb({ query: async (sql, params) => runSql(staged, sql, params) });
      Object.assign(state, staged);
      return result;
    } finally {
      release();
    }
  }

  return {
    state,
    reset,
    query: async (sql, params) => runSql(state, sql, params),
    withTransaction,
  };
}

const fakeRedis = createFakeRedis();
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
  redis: fakeRedis.client,
  redisSub: { on: vi.fn(), status: 'wait', disconnect: vi.fn() },
  bullConnection: { on: vi.fn(), status: 'wait', disconnect: vi.fn() },
  createBullConnection: vi.fn(() => ({
    on: vi.fn(),
    status: 'wait',
    disconnect: vi.fn(),
    quit: vi.fn().mockResolvedValue('OK'),
  })),
  connectRedis: vi.fn(),
  closeRedis: vi.fn(),
}));

const { default: app } = await import('../src/app.js');
const { computeWebhookHmac } = await import('../src/utils/hash.js');
const { startDispatchWorker, stopDispatchWorker } = await import(
  '../src/modules/dispatch/dispatch.worker.js'
);
const { closeDispatchQueue } = await import('../src/modules/dispatch/dispatch.queue.js');

function signWebhook(rawBody) {
  const ts = Math.floor(Date.now() / 1000);
  return `t=${ts},v1=${computeWebhookHmac(process.env.WEBHOOK_SECRET, ts, rawBody)}`;
}

async function seedActors({ riders, restaurants = 1, customers = 1, capacity = 2 }) {
  const res = await request(app).post('/api/eval/actors').send({
    riders,
    restaurants,
    customers,
    near: { lat: 12.9716, lng: 77.5946 },
    rider_capacity: capacity,
  });
  expect(res.status).toBe(201);
  return res.body;
}

async function createPaidOrder(customerToken, restaurantId, key) {
  const createRes = await request(app)
    .post('/api/orders')
    .set('Authorization', `Bearer ${customerToken}`)
    .set('Idempotency-Key', key)
    .send({ restaurant_id: restaurantId, total: 20 });
  expect(createRes.status).toBe(201);

  const payBody = JSON.stringify({
    id: `evt-${key}`,
    type: 'payment.succeeded',
    data: { order_id: createRes.body.id, amount: 20 },
  });
  const payRes = await request(app)
    .post('/api/payments/webhook')
    .set('Content-Type', 'application/json')
    .set('X-Signature', signWebhook(payBody))
    .send(payBody);
  expect(payRes.status).toBe(200);
  return createRes.body.id;
}

describe('G1: Dispatch & Assignment Concurrency Races', () => {
  beforeAll(() => {
    startDispatchWorker();
  });

  afterAll(async () => {
    await stopDispatchWorker();
    await closeDispatchQueue();
  });

  beforeEach(() => {
    fakeRedis.reset();
    fakeDb.reset();
    bullBus.reset();
  });

  it('1. parallel same-order accept race (15 calls across 5 riders): exactly 1 wins, 14 get 409', async () => {
    const actors = await seedActors({ riders: 5, capacity: 2 });
    const rest = actors.restaurants[0];
    const customer = actors.customers[0];

    const orderId = await createPaidOrder(customer.token, rest.id, 'g1-same-order');
    // Manually mark READY in DB without auto-dispatch to seed 5 competing offers cleanly.
    const order = fakeDb.state.orders.get(orderId);
    order.status = 'READY';

    const futureExpiry = new Date(Date.now() + 30_000).toISOString();
    const riderOffers = actors.riders.map((rider) => {
      const offerId = crypto.randomUUID();
      fakeDb.state.dispatchOffers.set(offerId, {
        id: offerId,
        order_id: orderId,
        rider_id: rider.id,
        status: 'PENDING',
        expires_at: futureExpiry,
        created_at: new Date().toISOString(),
      });
      return { rider, offerId };
    });

    const requests = riderOffers.flatMap(({ rider, offerId }) =>
      Array.from({ length: 3 }, () =>
        request(app)
          .post(`/api/riders/${rider.id}/offers/${offerId}/accept`)
          .set('Authorization', `Bearer ${rider.token}`),
      ),
    );

    const responses = await Promise.all(requests);
    const winners = responses.filter((r) => r.status === 200);
    const conflicts = responses.filter((r) => r.status === 409);

    expect(winners).toHaveLength(1);
    expect(conflicts).toHaveLength(14);
    expect(fakeDb.state.orders.get(orderId).rider_id).toBe(winners[0].body.rider_id);

    const acceptedCount = [...fakeDb.state.dispatchOffers.values()].filter(
      (o) => o.order_id === orderId && o.status === 'ACCEPTED',
    ).length;
    expect(acceptedCount).toBe(1);
    expect(fakeDb.state.doubleAssignments).toBe(0);
  });

  it('2. parallel capacity-cap race (6 offers for 1 rider with capacity=2): 2 succeed, 4 get 409 RIDER_CAPACITY_EXCEEDED', async () => {
    const actors = await seedActors({ riders: 1, capacity: 2 });
    const rider = actors.riders[0];
    const rest = actors.restaurants[0];
    const customer = actors.customers[0];

    const offerEntries = [];
    const futureExpiry = new Date(Date.now() + 30_000).toISOString();
    for (let i = 0; i < 6; i += 1) {
      const orderId = await createPaidOrder(customer.token, rest.id, `g1-cap-${i}`);
      fakeDb.state.orders.get(orderId).status = 'READY';
      const offerId = crypto.randomUUID();
      fakeDb.state.dispatchOffers.set(offerId, {
        id: offerId,
        order_id: orderId,
        rider_id: rider.id,
        status: 'PENDING',
        expires_at: futureExpiry,
        created_at: new Date().toISOString(),
      });
      offerEntries.push({ orderId, offerId });
    }

    const responses = await Promise.all(
      offerEntries.map(({ offerId }) =>
        request(app)
          .post(`/api/riders/${rider.id}/offers/${offerId}/accept`)
          .set('Authorization', `Bearer ${rider.token}`),
      ),
    );

    const winners = responses.filter((r) => r.status === 200);
    const capErrors = responses.filter(
      (r) => r.status === 409 && r.body.error.code === 'RIDER_CAPACITY_EXCEEDED',
    );

    expect(winners).toHaveLength(2);
    expect(capErrors).toHaveLength(4);
    expect(fakeDb.state.users.get(rider.id).active_order_count).toBe(2);
    expect(fakeDb.state.capacityViolations).toBe(0);
  });

  it('3. high-concurrency dispatch burst (10 online riders, 25 simultaneous READY orders): zero double assignments or capacity violations', async () => {
    const actors = await seedActors({ riders: 10, restaurants: 2, customers: 5, capacity: 2 });
    const [restA] = actors.restaurants;
    const restCoords = fakeDb.state.restaurants.get(restA.id);

    // Put all 10 riders online near restA.
    await Promise.all(
      actors.riders.map((rider, idx) =>
        request(app)
          .post(`/api/riders/${rider.id}/location`)
          .set('Authorization', `Bearer ${rider.token}`)
          .send({
            lat: restCoords.lat + idx * 0.0005,
            lng: restCoords.lng + idx * 0.0005,
          }),
      ),
    );

    // Create and pay 25 orders, then mark ALL 25 READY simultaneously.
    const orderIds = await Promise.all(
      Array.from({ length: 25 }, (_, idx) => {
        const customer = actors.customers[idx % actors.customers.length];
        return createPaidOrder(customer.token, restA.id, `g1-burst-${idx}`);
      }),
    );

    await Promise.all(
      orderIds.map((orderId) =>
        request(app)
          .post(`/api/orders/${orderId}/status`)
          .set('Authorization', `Bearer ${restA.token}`)
          .send({ status: 'READY' }),
      ),
    );

    // Continuously poll offers, accept, and deliver until all 25 orders reach DELIVERED.
    const deadline = Date.now() + 8_000;
    while (Date.now() < deadline) {
      const deliveredCount = orderIds.filter(
        (id) => fakeDb.state.orders.get(id).status === 'DELIVERED',
      ).length;
      if (deliveredCount === 25) break;

      await Promise.all(
        actors.riders.map(async (rider) => {
          const offersRes = await request(app)
            .get(`/api/riders/${rider.id}/offers`)
            .set('Authorization', `Bearer ${rider.token}`);

          for (const offer of offersRes.body.offers ?? []) {
            const acceptRes = await request(app)
              .post(`/api/riders/${rider.id}/offers/${offer.offer_id}/accept`)
              .set('Authorization', `Bearer ${rider.token}`);
            if (acceptRes.status === 200) {
              await request(app)
                .post(`/api/orders/${offer.order_id}/status`)
                .set('Authorization', `Bearer ${rider.token}`)
                .send({ status: 'PICKED_UP' });
              await request(app)
                .post(`/api/orders/${offer.order_id}/status`)
                .set('Authorization', `Bearer ${rider.token}`)
                .send({ status: 'DELIVERED' });
            }
          }
        }),
      );

      // Assert invariant continuously.
      for (const rider of actors.riders) {
        const u = fakeDb.state.users.get(rider.id);
        expect(u.active_order_count).toBeLessThanOrEqual(u.capacity);
      }
      await sleep(50);
    }

    // Verify all 25 orders resolved with strict invariants.
    for (const orderId of orderIds) {
      expect(fakeDb.state.orders.get(orderId).status).toBe('DELIVERED');
      const acceptedOffers = [...fakeDb.state.dispatchOffers.values()].filter(
        (o) => o.order_id === orderId && o.status === 'ACCEPTED',
      );
      expect(acceptedOffers).toHaveLength(1);
    }
    expect(fakeDb.state.doubleAssignments).toBe(0);
    expect(fakeDb.state.capacityViolations).toBe(0);
  });

  it('4. expiry-vs-accept race: late accept past OFFER_TIMEOUT_MS returns 409 OFFER_EXPIRED and cascades to next rider', async () => {
    const actors = await seedActors({ riders: 2, capacity: 2 });
    const [closerRider, secondRider] = actors.riders;
    const rest = actors.restaurants[0];
    const customer = actors.customers[0];
    const restCoords = fakeDb.state.restaurants.get(rest.id);

    await request(app)
      .post(`/api/riders/${closerRider.id}/location`)
      .set('Authorization', `Bearer ${closerRider.token}`)
      .send({ lat: restCoords.lat + 0.001, lng: restCoords.lng });
    await request(app)
      .post(`/api/riders/${secondRider.id}/location`)
      .set('Authorization', `Bearer ${secondRider.token}`)
      .send({ lat: restCoords.lat + 0.01, lng: restCoords.lng });

    const orderId = await createPaidOrder(customer.token, rest.id, 'g1-expiry-race');
    await request(app)
      .post(`/api/orders/${orderId}/status`)
      .set('Authorization', `Bearer ${rest.token}`)
      .send({ status: 'READY' });

    // Wait for first offer to closerRider.
    let firstOffer;
    const waitOfferDeadline = Date.now() + 2_000;
    while (Date.now() < waitOfferDeadline) {
      const res = await request(app)
        .get(`/api/riders/${closerRider.id}/offers`)
        .set('Authorization', `Bearer ${closerRider.token}`);
      firstOffer = (res.body.offers ?? []).find((o) => o.order_id === orderId);
      if (firstOffer) break;
      await sleep(25);
    }
    expect(firstOffer).toBeTruthy();

    // Wait just past OFFER_TIMEOUT_MS (300ms) so the late accept races with expiry worker.
    await sleep(340);

    const lateAccept = await request(app)
      .post(`/api/riders/${closerRider.id}/offers/${firstOffer.offer_id}/accept`)
      .set('Authorization', `Bearer ${closerRider.token}`);
    expect(lateAccept.status).toBe(409);
    expect(lateAccept.body.error.code).toBe('OFFER_EXPIRED');
    expect(fakeDb.state.orders.get(orderId).rider_id).not.toBe(closerRider.id);

    // Confirm cascade delivers a PENDING offer to secondRider.
    let secondOffer;
    const waitCascadeDeadline = Date.now() + 2_500;
    while (Date.now() < waitCascadeDeadline) {
      const res = await request(app)
        .get(`/api/riders/${secondRider.id}/offers`)
        .set('Authorization', `Bearer ${secondRider.token}`);
      secondOffer = (res.body.offers ?? []).find((o) => o.order_id === orderId);
      if (secondOffer) break;
      await sleep(25);
    }
    expect(secondOffer).toBeTruthy();
    expect(fakeDb.state.dispatchOffers.get(firstOffer.offer_id).status).toBe('EXPIRED');
  });
});
