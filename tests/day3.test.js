import crypto from 'node:crypto';
import { afterAll, beforeAll, beforeEach, describe, expect, it, vi } from 'vitest';
import request from 'supertest';

// Override timing defaults for fast deterministic tests ONLY.
process.env.NODE_ENV = 'test';
process.env.DATABASE_URL = 'postgresql://postgres:postgres@localhost:5432/tomato_test';
process.env.REDIS_URL = 'redis://localhost:6379';
process.env.JWT_SECRET = 'test-jwt-secret-key-at-least-16-chars';
process.env.WEBHOOK_SECRET = 'whsec_aiopen_r2_test';
process.env.ENABLE_EVAL_ROUTES = 'true';
process.env.RIDER_OFFLINE_TTL_SEC = '2';
process.env.OFFER_TIMEOUT_MS = '1500';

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

async function waitFor(predicate, { timeoutMs = 4_000, intervalMs = 40 } = {}) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const val = await predicate();
    if (val) return val;
    await sleep(intervalMs);
  }
  throw new Error(`Timed out after ${timeoutMs}ms waiting for condition`);
}

/**
 * In-memory Redis double implementing GEOADD, GEOSEARCH, SET EX, MGET, ZREM,
 * SADD, SREM, SMEMBERS, PUBLISH, and pipelining with real TTL expiration.
 */
function createFakeRedis() {
  const geo = new Map(); // member -> { lng, lat }
  const kv = new Map(); // key -> { value, expiresAt }
  const sets = new Map(); // key -> Set<string>
  const published = [];
  const geoCalls = [];
  const zremCalls = [];

  function reset() {
    geo.clear();
    kv.clear();
    sets.clear();
    published.length = 0;
    geoCalls.length = 0;
    zremCalls.length = 0;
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

  function executeCommand(name, args) {
    switch (name) {
      case 'geoadd': {
        const [, lng, lat, member] = args;
        geoCalls.push({ lng: Number(lng), lat: Number(lat), member });
        geo.set(member, { lng: Number(lng), lat: Number(lat) });
        return 1;
      }
      case 'set': {
        const [key, value, exFlag, ttlSec] = args;
        const expiresAt =
          exFlag && String(exFlag).toUpperCase() === 'EX'
            ? Date.now() + Number(ttlSec) * 1_000
            : null;
        kv.set(key, { value: String(value), expiresAt });
        return 'OK';
      }
      case 'mget': {
        return args.map((key) => getLiveKey(key));
      }
      case 'publish': {
        const [channel, message] = args;
        published.push({ channel, message: JSON.parse(message) });
        return 1;
      }
      default:
        throw new Error(`Unsupported fake Redis command: ${name}`);
    }
  }

  function pipeline() {
    const queued = [];
    const api = {
      geoadd: (...args) => {
        queued.push(['geoadd', args]);
        return api;
      },
      set: (...args) => {
        queued.push(['set', args]);
        return api;
      },
      mget: (...args) => {
        queued.push(['mget', args]);
        return api;
      },
      publish: (...args) => {
        queued.push(['publish', args]);
        return api;
      },
      async exec() {
        return queued.map(([name, args]) => [null, executeCommand(name, args)]);
      },
    };
    return api;
  }

  const client = {
    status: 'ready',
    on: vi.fn(),
    disconnect: vi.fn(),
    quit: vi.fn().mockResolvedValue('OK'),
    ping: vi.fn().mockResolvedValue('PONG'),
    pipeline,
    async geosearch(_key, _mode, lng, lat, _byRadius, radiusKm, _unit, _order, _countKw, limit) {
      const results = [];
      for (const [member, coords] of geo.entries()) {
        const dist = haversineKm(Number(lat), Number(lng), coords.lat, coords.lng);
        if (dist <= Number(radiusKm)) {
          results.push([member, dist.toFixed(4), dist]);
        }
      }
      results.sort((a, b) => a[2] - b[2]);
      return results.slice(0, Number(limit)).map(([member, distStr]) => [member, distStr]);
    },
    async zrem(_key, ...members) {
      zremCalls.push(...members);
      let removed = 0;
      for (const member of members) {
        if (geo.delete(member)) removed += 1;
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
    async publish(channel, message) {
      return executeCommand('publish', [channel, message]);
    },
    async get(key) {
      return getLiveKey(key);
    },
    async geopos(_key, member) {
      const coords = geo.get(member);
      if (!coords) return [null];
      return [[String(coords.lng), String(coords.lat)]];
    },
  };

  return { geo, kv, sets, published, geoCalls, zremCalls, reset, client };
}

/**
 * In-memory BullMQ Queue/Worker double preserving real delayed timers,
 * deterministic jobId deduplication, and clean worker.close() teardown.
 */
const bullBus = {
  workers: new Map(), // queueName -> { processor }
  timers: new Set(),
  seenJobIds: new Set(),
  suppressJobTypes: new Set(),
  reset() {
    for (const timer of this.timers) clearTimeout(timer);
    this.timers.clear();
    this.seenJobIds.clear();
    this.suppressJobTypes.clear();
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
      if (opts.jobId) {
        bullBus.seenJobIds.add(opts.jobId);
      }

      if (bullBus.suppressJobTypes.has(jobName)) {
        return { id: opts.jobId ?? crypto.randomUUID(), name: jobName, data };
      }

      const delay = Math.max(0, Number(opts.delay ?? 0));
      const job = { id: opts.jobId ?? crypto.randomUUID(), name: jobName, data };

      const timer = setTimeout(async () => {
        bullBus.timers.delete(timer);
        const workerEntry = bullBus.workers.get(this.name);
        if (!workerEntry) return;
        try {
          await workerEntry.processor(job);
        } catch (err) {
          workerEntry.emit('failed', job, err);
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

/**
 * Transactional in-memory PostgreSQL double enforcing:
 * - Strict serialized transactions (simulating row-level `FOR UPDATE` locks)
 * - Partial unique index `idx_one_accepted_offer_per_order` (23505)
 * - Check constraint `valid_rider_capacity` (23514)
 * - DB clock `expires_at <= NOW()` checks
 * - Candidate query `unnest($1::uuid[]) WITH ORDINALITY` + pending-offer capacity check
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
    totalQueryCalls: 0,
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
    state.totalQueryCalls = 0;
  }

  function clone(val) {
    return val === undefined ? undefined : structuredClone(val);
  }

  function makePgError(code, message) {
    const err = new Error(message);
    err.code = code;
    return err;
  }

  function runSql(target, rawSql, params = []) {
    target.totalQueryCalls = (target.totalQueryCalls ?? 0) + 1;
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

    if (sql.startsWith('SELECT id, rider_id, delivery_lat, delivery_lng FROM orders WHERE rider_id = ANY')) {
      const riderSet = new Set(params[0] ?? []);
      const rows = [];
      for (const order of target.orders.values()) {
        if (
          order.rider_id &&
          riderSet.has(order.rider_id) &&
          (order.status === 'READY' || order.status === 'PICKED_UP')
        ) {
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

    if (
      sql === 'SELECT * FROM users WHERE id = $1 FOR UPDATE' ||
      sql === 'SELECT id FROM users WHERE id = $1 FOR UPDATE'
    ) {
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
      return {
        rows: [{ ...clone(offer), is_expired: new Date(offer.expires_at).getTime() <= nowMs }],
      };
    }

    if (
      sql ===
      "SELECT id FROM dispatch_offers WHERE order_id = $1 AND status = 'PENDING' AND expires_at > NOW() LIMIT 1"
    ) {
      for (const offer of target.dispatchOffers.values()) {
        if (
          offer.order_id === params[0] &&
          offer.status === 'PENDING' &&
          new Date(offer.expires_at).getTime() > nowMs
        ) {
          return { rows: [{ id: offer.id }] };
        }
      }
      return { rows: [] };
    }

    if (
      sql.startsWith('SELECT id AS offer_id, order_id, expires_at FROM dispatch_offers')
    ) {
      const rows = [];
      for (const offer of target.dispatchOffers.values()) {
        if (
          offer.rider_id === params[0] &&
          offer.status === 'PENDING' &&
          new Date(offer.expires_at).getTime() > nowMs
        ) {
          rows.push({
            offer_id: offer.id,
            order_id: offer.order_id,
            expires_at: offer.expires_at,
            created_at: offer.created_at,
          });
        }
      }
      rows.sort((a, b) => a.created_at.localeCompare(b.created_at));
      return {
        rows: rows.map(({ offer_id, order_id, expires_at }) => ({ offer_id, order_id, expires_at })),
      };
    }

    if (
      sql ===
      "SELECT DISTINCT rider_id FROM dispatch_offers WHERE order_id = $1 AND status IN ('EXPIRED', 'DECLINED')"
    ) {
      const ids = new Set();
      for (const offer of target.dispatchOffers.values()) {
        if (
          offer.order_id === params[0] &&
          (offer.status === 'EXPIRED' || offer.status === 'DECLINED')
        ) {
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
          if (
            offer.rider_id === candidateId &&
            offer.status === 'PENDING' &&
            new Date(offer.expires_at).getTime() > nowMs
          ) {
            pendingCount += 1;
          }
          if (
            offer.order_id === orderId &&
            offer.rider_id === candidateId &&
            (offer.status === 'PENDING' ||
              offer.status === 'DECLINED' ||
              offer.status === 'EXPIRED')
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
        const user = {
          id,
          role: params[i],
          name: params[i + 1],
          capacity: params[i + 2],
          active_order_count: params[i + 3],
          created_at: nowIso,
        };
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
      if (target.idempotencyKeys.has(pk)) {
        throw makePgError('23505', 'idempotency_keys_pkey');
      }
      const rec = {
        key: params[0],
        user_id: params[1],
        request_hash: params[2],
        status_code: params[3],
        response_body: JSON.parse(params[4]),
        created_at: nowIso,
      };
      target.idempotencyKeys.set(pk, rec);
      return { rows: [clone(rec)] };
    }

    if (sql.startsWith('INSERT INTO processed_webhooks (')) {
      const eventId = params[0];
      if (target.processedWebhooks.has(eventId)) {
        return { rows: [] };
      }
      target.processedWebhooks.set(eventId, {
        event_id: eventId,
        event_type: params[1],
        processed_at: nowIso,
      });
      return { rows: [{ event_id: eventId }] };
    }

    if (sql.startsWith('INSERT INTO dispatch_offers (')) {
      const [orderId, riderId, ttlMs] = params;
      for (const existing of target.dispatchOffers.values()) {
        if (
          existing.order_id === orderId &&
          existing.rider_id === riderId &&
          existing.status === 'PENDING'
        ) {
          throw makePgError('23505', 'idx_one_pending_offer_per_order_rider');
        }
      }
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
      const isNullFrom = sql.includes('VALUES ($1, NULL, $2, $3, $4::jsonb)');
      const isNullActor = sql.includes('VALUES ($1, $2, $3, NULL, $4::jsonb)');
      const isReadyReady = sql.includes("VALUES ($1, 'READY', 'READY', $2, $3::jsonb)");

      let event;
      if (isNullFrom) {
        event = {
          id: target.nextEventId++,
          order_id: params[0],
          from_status: null,
          to_status: params[1],
          actor_id: params[2],
          metadata: JSON.parse(params[3]),
          created_at: nowIso,
        };
      } else if (isNullActor) {
        event = {
          id: target.nextEventId++,
          order_id: params[0],
          from_status: params[1],
          to_status: params[2],
          actor_id: null,
          metadata: JSON.parse(params[3]),
          created_at: nowIso,
        };
      } else if (isReadyReady) {
        event = {
          id: target.nextEventId++,
          order_id: params[0],
          from_status: 'READY',
          to_status: 'READY',
          actor_id: params[1],
          metadata: JSON.parse(params[2]),
          created_at: nowIso,
        };
      } else {
        event = {
          id: target.nextEventId++,
          order_id: params[0],
          from_status: params[1],
          to_status: params[2],
          actor_id: params[3],
          metadata: JSON.parse(params[4]),
          created_at: nowIso,
        };
      }
      target.orderEvents.push(event);
      return { rows: [clone(event)] };
    }

    if (
      sql ===
      "UPDATE dispatch_offers SET status = 'EXPIRED' WHERE id = $1 AND status = 'PENDING' RETURNING id, order_id, rider_id"
    ) {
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
          throw makePgError('23505', 'idx_one_accepted_offer_per_order');
        }
      }
      offer.status = 'ACCEPTED';
      return { rows: [] };
    }

    if (
      sql ===
      "UPDATE dispatch_offers SET status = 'CANCELLED' WHERE order_id = $1 AND id <> $2 AND status = 'PENDING'"
    ) {
      for (const offer of target.dispatchOffers.values()) {
        if (offer.order_id === params[0] && offer.id !== params[1] && offer.status === 'PENDING') {
          offer.status = 'CANCELLED';
        }
      }
      return { rows: [] };
    }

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

    if (sql === 'UPDATE users SET active_order_count = active_order_count + 1 WHERE id = $1') {
      const user = target.users.get(params[0]);
      if (user) {
        if (user.active_order_count + 1 > user.capacity) {
          throw makePgError('23514', 'valid_rider_capacity');
        }
        user.active_order_count += 1;
      }
      return { rows: [] };
    }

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

    if (sql.startsWith('UPDATE orders SET ')) {
      if (sql.includes('rider_id = $1, updated_at = NOW() WHERE id = $2 RETURNING *')) {
        const order = target.orders.get(params[1]);
        if (!order) return { rows: [] };
        order.rider_id = params[0];
        order.updated_at = nowIso;
        return { rows: [clone(order)] };
      }

      const order = target.orders.get(params[0]);
      if (!order) return { rows: [] };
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
      } else {
        throw new Error(`Unsupported UPDATE orders SQL in Day 3 fake DB: ${sql}`);
      }
      return { rows: [clone(order)] };
    }

    throw new Error(`Unsupported SQL in Day 3 fake DB: ${sql}`);
  }

  async function query(sql, params = []) {
    return runSql(state, sql, params);
  }

  async function withTransaction(callback) {
    // Serialize transactions like PostgreSQL `SELECT ... FOR UPDATE` row locks.
    let release;
    const prev = txChain;
    txChain = new Promise((resolve) => {
      release = resolve;
    });
    await prev;

    const staged = {
      users: structuredClone(state.users),
      restaurants: structuredClone(state.restaurants),
      orders: structuredClone(state.orders),
      idempotencyKeys: structuredClone(state.idempotencyKeys),
      dispatchOffers: structuredClone(state.dispatchOffers),
      processedWebhooks: structuredClone(state.processedWebhooks),
      orderEvents: structuredClone(state.orderEvents),
      nextEventId: state.nextEventId,
      totalQueryCalls: state.totalQueryCalls,
    };

    try {
      const client = {
        async query(sql, params = []) {
          return runSql(staged, sql, params);
        },
      };
      const result = await callback(client);
      state.users = staged.users;
      state.restaurants = staged.restaurants;
      state.orders = staged.orders;
      state.idempotencyKeys = staged.idempotencyKeys;
      state.dispatchOffers = staged.dispatchOffers;
      state.processedWebhooks = staged.processedWebhooks;
      state.orderEvents = staged.orderEvents;
      state.nextEventId = staged.nextEventId;
      state.totalQueryCalls = staged.totalQueryCalls;
      return result;
    } finally {
      release();
    }
  }

  return { state, reset, query, withTransaction };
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
const { getOnlineNearbyRiders } = await import('../src/modules/riders/riders.service.js');

function signWebhook(rawBody) {
  const ts = Math.floor(Date.now() / 1000);
  const sig = computeWebhookHmac(process.env.WEBHOOK_SECRET, ts, rawBody);
  return `t=${ts},v1=${sig}`;
}

async function seedActors({ riders = 2, restaurants = 1, customers = 1, capacity = 2 } = {}) {
  const res = await request(app)
    .post('/api/eval/actors')
    .send({
      riders,
      restaurants,
      customers,
      near: { lat: 12.9716, lng: 77.5946 },
      rider_capacity: capacity,
    });
  expect(res.status).toBe(201);
  return res.body;
}

async function createPaidReadyOrder({ customerToken, restaurantToken, restaurantId, key }) {
  const createRes = await request(app)
    .post('/api/orders')
    .set('Authorization', `Bearer ${customerToken}`)
    .set('Idempotency-Key', key)
    .send({ restaurant_id: restaurantId, total: 25 });
  expect(createRes.status).toBe(201);
  const orderId = createRes.body.id;

  const payBody = JSON.stringify({
    id: `evt-${key}`,
    type: 'payment.succeeded',
    data: { order_id: orderId, amount: 25 },
  });
  const payRes = await request(app)
    .post('/api/payments/webhook')
    .set('Content-Type', 'application/json')
    .set('X-Signature', signWebhook(payBody))
    .send(payBody);
  expect(payRes.status).toBe(200);

  const readyRes = await request(app)
    .post(`/api/orders/${orderId}/status`)
    .set('Authorization', `Bearer ${restaurantToken}`)
    .send({ status: 'READY' });
  expect(readyRes.status).toBe(200);
  return orderId;
}

describe('Day 3: Redis GEO Rider Telemetry (M3), Async Dispatch & Atomic Accept (M4)', () => {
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

  it('M3: ingests rider GPS pings (lng first, zero PG writes), detects offline after TTL, and prunes stale riders', async () => {
    const actors = await seedActors({ riders: 2, restaurants: 1, customers: 1 });
    const [riderOffline, riderOnline] = actors.riders;
    const rest = actors.restaurants[0];
    const customer = actors.customers[0];
    const restCoords = fakeDb.state.restaurants.get(rest.id);

    // Confirm wrong rider cannot ping another rider's location.
    const forbiddenPing = await request(app)
      .post(`/api/riders/${riderOffline.id}/location`)
      .set('Authorization', `Bearer ${riderOnline.token}`)
      .send({ lat: restCoords.lat, lng: restCoords.lng });
    expect(forbiddenPing.status).toBe(403);

    // Reject polar coordinates outside Redis GEO Web Mercator bounds (±85.05112878) with 400.
    const outOfBoundsPing = await request(app)
      .post(`/api/riders/${riderOffline.id}/location`)
      .set('Authorization', `Bearer ${riderOffline.token}`)
      .send({ lat: 90, lng: 180 });
    expect(outOfBoundsPing.status).toBe(400);
    expect(outOfBoundsPing.body.error.code).toBe('VALIDATION_ERROR');
    expect(fakeRedis.geoCalls).toHaveLength(0);

    const dbCallsBeforePing = fakeDb.state.totalQueryCalls;
    const pingRes = await request(app)
      .post(`/api/riders/${riderOffline.id}/location`)
      .set('Authorization', `Bearer ${riderOffline.token}`)
      .send({ lat: restCoords.lat, lng: restCoords.lng, speed: 6.5, heading: 90 });

    expect(pingRes.status).toBe(200);
    expect(pingRes.body).toEqual({
      rider_id: riderOffline.id,
      lat: restCoords.lat,
      lng: restCoords.lng,
      online: true,
      ttl_seconds: 2,
    });
    // Zero Postgres queries on location ping.
    expect(fakeDb.state.totalQueryCalls).toBe(dbCallsBeforePing);
    // Redis GEOADD received longitude BEFORE latitude.
    expect(fakeRedis.geoCalls[0]).toEqual({
      lng: restCoords.lng,
      lat: restCoords.lat,
      member: riderOffline.id,
    });

    // Wait >2s so riderOffline heartbeat expires.
    await sleep(2_150);

    // Ping riderOnline farther away (~1.5km) so it is the only online rider.
    await request(app)
      .post(`/api/riders/${riderOnline.id}/location`)
      .set('Authorization', `Bearer ${riderOnline.token}`)
      .send({ lat: restCoords.lat + 0.012, lng: restCoords.lng });

    const nearby = await getOnlineNearbyRiders(restCoords.lat, restCoords.lng, 5, 20);
    expect(nearby.online.map((r) => r.riderId)).toEqual([riderOnline.id]);
    expect(nearby.staleIds).toEqual([riderOffline.id]);
    expect(fakeRedis.zremCalls).toContain(riderOffline.id);

    // Dispatch skips offline rider and offers to riderOnline.
    const orderId = await createPaidReadyOrder({
      customerToken: customer.token,
      restaurantToken: rest.token,
      restaurantId: rest.id,
      key: 'offline-skip-key',
    });

    await waitFor(async () => {
      const res = await request(app)
        .get(`/api/riders/${riderOnline.id}/offers`)
        .set('Authorization', `Bearer ${riderOnline.token}`);
      return res.body.offers.some((o) => o.order_id === orderId);
    });

    const offlineOffers = await request(app)
      .get(`/api/riders/${riderOffline.id}/offers`)
      .set('Authorization', `Bearer ${riderOffline.token}`);
    expect(offlineOffers.body.offers).toEqual([]);
  });

  it('M4: dispatches READY order to nearest rider first and cascades after OFFER_TIMEOUT_MS', async () => {
    const actors = await seedActors({ riders: 2, restaurants: 1, customers: 1 });
    const [closerRider, fartherRider] = actors.riders;
    const rest = actors.restaurants[0];
    const customer = actors.customers[0];
    const restCoords = fakeDb.state.restaurants.get(rest.id);

    // closerRider ~220m away, fartherRider ~1.8km away
    await request(app)
      .post(`/api/riders/${closerRider.id}/location`)
      .set('Authorization', `Bearer ${closerRider.token}`)
      .send({ lat: restCoords.lat + 0.002, lng: restCoords.lng });
    await request(app)
      .post(`/api/riders/${fartherRider.id}/location`)
      .set('Authorization', `Bearer ${fartherRider.token}`)
      .send({ lat: restCoords.lat + 0.016, lng: restCoords.lng });

    const orderId = await createPaidReadyOrder({
      customerToken: customer.token,
      restaurantToken: rest.token,
      restaurantId: rest.id,
      key: 'nearest-cascade-key',
    });

    // Closer rider receives offer first.
    const firstOffer = await waitFor(async () => {
      const res = await request(app)
        .get(`/api/riders/${closerRider.id}/offers`)
        .set('Authorization', `Bearer ${closerRider.token}`);
      return res.body.offers.find((o) => o.order_id === orderId);
    });
    expect(firstOffer.offer_id).toBeTruthy();
    expect(firstOffer.expires_at).toBeTruthy();

    const fartherInitial = await request(app)
      .get(`/api/riders/${fartherRider.id}/offers`)
      .set('Authorization', `Bearer ${fartherRider.token}`);
    expect(fartherInitial.body.offers).toEqual([]);

    // Ignore offer -> after OFFER_TIMEOUT_MS (1.5s), closer offer expires and cascades to fartherRider.
    const cascadedOffer = await waitFor(
      async () => {
        const res = await request(app)
          .get(`/api/riders/${fartherRider.id}/offers`)
          .set('Authorization', `Bearer ${fartherRider.token}`);
        return res.body.offers.find((o) => o.order_id === orderId);
      },
      { timeoutMs: 4_000 },
    );

    expect(cascadedOffer.offer_id).toBeTruthy();
    expect(fakeDb.state.dispatchOffers.get(firstOffer.offer_id).status).toBe('EXPIRED');
    expect(fakeDb.state.dispatchOffers.get(cascadedOffer.offer_id).status).toBe('PENDING');
  });

  it('rejects late accept after expires_at passes (409 OFFER_EXPIRED) even before expiry worker fires', async () => {
    const actors = await seedActors({ riders: 1, restaurants: 1, customers: 1 });
    const rider = actors.riders[0];
    const rest = actors.restaurants[0];
    const customer = actors.customers[0];
    const restCoords = fakeDb.state.restaurants.get(rest.id);

    // Suppress automatic expire-offer worker so we prove DB clock is source of truth.
    bullBus.suppressJobTypes.add('expire-offer');

    await request(app)
      .post(`/api/riders/${rider.id}/location`)
      .set('Authorization', `Bearer ${rider.token}`)
      .send({ lat: restCoords.lat + 0.001, lng: restCoords.lng });

    const orderId = await createPaidReadyOrder({
      customerToken: customer.token,
      restaurantToken: rest.token,
      restaurantId: rest.id,
      key: 'late-accept-key',
    });

    const offer = await waitFor(async () => {
      const res = await request(app)
        .get(`/api/riders/${rider.id}/offers`)
        .set('Authorization', `Bearer ${rider.token}`);
      return res.body.offers.find((o) => o.order_id === orderId);
    });

    // Move expires_at into the past directly (simulating t = 30.2s before worker executes).
    fakeDb.state.dispatchOffers.get(offer.offer_id).expires_at = new Date(
      Date.now() - 500,
    ).toISOString();

    const lateRes = await request(app)
      .post(`/api/riders/${rider.id}/offers/${offer.offer_id}/accept`)
      .set('Authorization', `Bearer ${rider.token}`);

    expect(lateRes.status).toBe(409);
    expect(lateRes.body.error.code).toBe('OFFER_EXPIRED');
    // Expiry MUST be committed (not rolled back), and order MUST remain unassigned.
    expect(fakeDb.state.dispatchOffers.get(offer.offer_id).status).toBe('EXPIRED');
    expect(fakeDb.state.orders.get(orderId).rider_id).toBeNull();
  });

  it('enforces rider capacity (max 2), fans out active-order location via Pub/Sub, and frees slot on DELIVERED', async () => {
    const actors = await seedActors({ riders: 1, restaurants: 1, customers: 1, capacity: 2 });
    const rider = actors.riders[0];
    const rest = actors.restaurants[0];
    const customer = actors.customers[0];
    const restCoords = fakeDb.state.restaurants.get(rest.id);

    // Suppress dispatch so we deterministically attach 3 pending offers to test accept capacity guard.
    bullBus.suppressJobTypes.add('dispatch-order');

    const orderIds = [];
    for (let i = 1; i <= 3; i += 1) {
      orderIds.push(
        await createPaidReadyOrder({
          customerToken: customer.token,
          restaurantToken: rest.token,
          restaurantId: rest.id,
          key: `cap-order-${i}`,
        }),
      );
    }

    const offerIds = orderIds.map((orderId) => {
      const offerId = crypto.randomUUID();
      fakeDb.state.dispatchOffers.set(offerId, {
        id: offerId,
        order_id: orderId,
        rider_id: rider.id,
        status: 'PENDING',
        expires_at: new Date(Date.now() + 30_000).toISOString(),
        created_at: new Date().toISOString(),
      });
      return offerId;
    });

    // Accept first 2 orders -> succeed (active_order_count = 2).
    const accept1 = await request(app)
      .post(`/api/riders/${rider.id}/offers/${offerIds[0]}/accept`)
      .set('Authorization', `Bearer ${rider.token}`);
    expect(accept1.status).toBe(200);
    expect(accept1.body.order.rider_id).toBe(rider.id);

    const accept2 = await request(app)
      .post(`/api/riders/${rider.id}/offers/${offerIds[1]}/accept`)
      .set('Authorization', `Bearer ${rider.token}`);
    expect(accept2.status).toBe(200);
    expect(fakeDb.state.users.get(rider.id).active_order_count).toBe(2);

    // Location ping should fan out to both active orders via Redis Pub/Sub.
    fakeRedis.published.length = 0;
    const pingActive = await request(app)
      .post(`/api/riders/${rider.id}/location`)
      .set('Authorization', `Bearer ${rider.token}`)
      .send({ lat: restCoords.lat + 0.003, lng: restCoords.lng + 0.003 });
    expect(pingActive.status).toBe(200);
    const locationChannels = fakeRedis.published
      .filter((p) => p.message.type === 'location')
      .map((p) => p.channel)
      .sort();
    expect(locationChannels).toEqual(
      [`order:track:${orderIds[0]}`, `order:track:${orderIds[1]}`].sort(),
    );

    // Third accept MUST fail with 409 RIDER_CAPACITY_EXCEEDED.
    const accept3Fail = await request(app)
      .post(`/api/riders/${rider.id}/offers/${offerIds[2]}/accept`)
      .set('Authorization', `Bearer ${rider.token}`);
    expect(accept3Fail.status).toBe(409);
    expect(accept3Fail.body.error.code).toBe('RIDER_CAPACITY_EXCEEDED');
    expect(fakeDb.state.users.get(rider.id).active_order_count).toBe(2);

    // Deliver order 1 -> decrements active_order_count to 1 and removes from Redis active set.
    await request(app)
      .post(`/api/orders/${orderIds[0]}/status`)
      .set('Authorization', `Bearer ${rider.token}`)
      .send({ status: 'PICKED_UP' });
    const deliverRes = await request(app)
      .post(`/api/orders/${orderIds[0]}/status`)
      .set('Authorization', `Bearer ${rider.token}`)
      .send({ status: 'DELIVERED' });
    expect(deliverRes.status).toBe(200);
    expect(fakeDb.state.users.get(rider.id).active_order_count).toBe(1);
    expect(await fakeRedis.client.smembers(`rider:active_orders:${rider.id}`)).toEqual([
      orderIds[1],
    ]);

    // Now accepting order 3 succeeds.
    const accept3Ok = await request(app)
      .post(`/api/riders/${rider.id}/offers/${offerIds[2]}/accept`)
      .set('Authorization', `Bearer ${rider.token}`);
    expect(accept3Ok.status).toBe(200);
    expect(fakeDb.state.users.get(rider.id).active_order_count).toBe(2);
  });

  it('prevents double assignment under 10 parallel POST /accept requests (exactly 1 wins, 9 get 409)', async () => {
    const actors = await seedActors({ riders: 2, restaurants: 1, customers: 1, capacity: 2 });
    const [riderA, riderB] = actors.riders;
    const rest = actors.restaurants[0];
    const customer = actors.customers[0];

    bullBus.suppressJobTypes.add('dispatch-order');

    const orderId = await createPaidReadyOrder({
      customerToken: customer.token,
      restaurantToken: rest.token,
      restaurantId: rest.id,
      key: 'race-order-key',
    });

    const offerAId = crypto.randomUUID();
    const offerBId = crypto.randomUUID();
    const futureExpiry = new Date(Date.now() + 30_000).toISOString();

    fakeDb.state.dispatchOffers.set(offerAId, {
      id: offerAId,
      order_id: orderId,
      rider_id: riderA.id,
      status: 'PENDING',
      expires_at: futureExpiry,
      created_at: new Date().toISOString(),
    });
    fakeDb.state.dispatchOffers.set(offerBId, {
      id: offerBId,
      order_id: orderId,
      rider_id: riderB.id,
      status: 'PENDING',
      expires_at: futureExpiry,
      created_at: new Date().toISOString(),
    });

    // Fire 10 parallel accept calls (5 from riderA, 5 from riderB).
    const calls = [
      ...Array.from({ length: 5 }, () =>
        request(app)
          .post(`/api/riders/${riderA.id}/offers/${offerAId}/accept`)
          .set('Authorization', `Bearer ${riderA.token}`),
      ),
      ...Array.from({ length: 5 }, () =>
        request(app)
          .post(`/api/riders/${riderB.id}/offers/${offerBId}/accept`)
          .set('Authorization', `Bearer ${riderB.token}`),
      ),
    ];

    const responses = await Promise.all(calls);
    const winners = responses.filter((r) => r.status === 200);
    const conflicts = responses.filter((r) => r.status === 409);

    expect(winners).toHaveLength(1);
    expect(conflicts).toHaveLength(9);

    const assignedRiderId = fakeDb.state.orders.get(orderId).rider_id;
    expect(assignedRiderId).toBe(winners[0].body.rider_id);

    const acceptedOffers = [...fakeDb.state.dispatchOffers.values()].filter(
      (o) => o.order_id === orderId && o.status === 'ACCEPTED',
    );
    expect(acceptedOffers).toHaveLength(1);
    expect(acceptedOffers[0].rider_id).toBe(assignedRiderId);
    expect(fakeDb.state.users.get(assignedRiderId).active_order_count).toBe(1);
  });
});
