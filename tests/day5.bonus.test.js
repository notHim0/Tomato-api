import crypto from 'node:crypto';
import express from 'express';
import { beforeEach, describe, expect, it, vi } from 'vitest';
import request from 'supertest';

process.env.NODE_ENV = 'test';
process.env.DATABASE_URL = 'postgresql://postgres:postgres@localhost:5432/tomato_test';
process.env.REDIS_URL = 'redis://localhost:6379';
process.env.JWT_SECRET = 'test-jwt-secret-key-at-least-16-chars';
process.env.WEBHOOK_SECRET = 'whsec_aiopen_r2_test';
process.env.ENABLE_EVAL_ROUTES = 'true';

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

function createFakeRedis() {
  const geo = new Map();
  const kv = new Map();
  const zsets = new Map(); // key -> Array<{ score, member }>

  function reset() {
    geo.clear();
    kv.clear();
    zsets.clear();
  }

  function pipeline() {
    const ops = [];
    const api = {
      mget: (...args) => {
        ops.push(['mget', args]);
        return api;
      },
      zremrangebyscore: (...args) => {
        ops.push(['zremrangebyscore', args]);
        return api;
      },
      zcard: (...args) => {
        ops.push(['zcard', args]);
        return api;
      },
      zadd: (...args) => {
        ops.push(['zadd', args]);
        return api;
      },
      pexpire: (...args) => {
        ops.push(['pexpire', args]);
        return api;
      },
      async exec() {
        return ops.map(([name, args]) => {
          if (name === 'mget') {
            return [null, args.map((k) => kv.get(k) ?? null)];
          }
          if (name === 'zremrangebyscore') {
            const [key, min, max] = args;
            const list = zsets.get(key) ?? [];
            const kept = list.filter((entry) => entry.score < Number(min) || entry.score > Number(max));
            zsets.set(key, kept);
            return [null, list.length - kept.length];
          }
          if (name === 'zcard') {
            const [key] = args;
            return [null, (zsets.get(key) ?? []).length];
          }
          if (name === 'zadd') {
            const [key, score, member] = args;
            if (!zsets.has(key)) zsets.set(key, []);
            zsets.get(key).push({ score: Number(score), member });
            return [null, 1];
          }
          if (name === 'pexpire') {
            return [null, 1];
          }
          return [null, null];
        });
      },
    };
    return api;
  }

  return {
    geo,
    kv,
    zsets,
    reset,
    client: {
      status: 'ready',
      on: vi.fn(),
      disconnect: vi.fn(),
      quit: vi.fn().mockResolvedValue('OK'),
      ping: vi.fn().mockResolvedValue('PONG'),
      pipeline,
      async geosearch(_key, _mode, lng, lat, _byRadius, radiusKm, _unit, _order, _countKw, limit) {
        const rows = [];
        for (const [member, coords] of geo.entries()) {
          const dist = haversineKm(Number(lat), Number(lng), coords.lat, coords.lng);
          if (dist <= Number(radiusKm)) rows.push([member, dist.toFixed(4), dist]);
        }
        rows.sort((a, b) => a[2] - b[2]);
        return rows.slice(0, Number(limit)).map(([member, distStr]) => [member, distStr]);
      },
      async zrem(key, ...members) {
        if (key === 'riders:geo') {
          for (const m of members) geo.delete(m);
          return members.length;
        }
        const list = zsets.get(key) ?? [];
        const removeSet = new Set(members);
        zsets.set(key, list.filter((e) => !removeSet.has(e.member)));
        return 1;
      },
      async scan() {
        return ['0', [...kv.keys()].filter((k) => k.startsWith('rider:heartbeat:'))];
      },
      async publish() {
        return 1;
      },
    },
  };
}

function createFakeDb() {
  const state = {
    users: new Map(),
    restaurants: new Map(),
    orders: new Map(),
    dispatchOffers: new Map(),
    orderEvents: [],
    activeDemandOverride: null,
  };

  function reset() {
    state.users.clear();
    state.restaurants.clear();
    state.orders.clear();
    state.dispatchOffers.clear();
    state.orderEvents.length = 0;
    state.activeDemandOverride = null;
  }

  async function query(rawSql, params = []) {
    const sql = rawSql.replace(/\s+/g, ' ').trim();
    const nowIso = new Date().toISOString();

    if (sql.startsWith('SELECT COUNT(*)::int AS active_demand FROM orders')) {
      if (state.activeDemandOverride !== null) {
        return { rows: [{ active_demand: state.activeDemandOverride }] };
      }
      let count = 0;
      for (const order of state.orders.values()) {
        if (order.status === 'READY' && order.rider_id === null) count += 1;
      }
      return { rows: [{ active_demand: count }] };
    }

    if (sql.startsWith('SELECT o.id, o.status, o.rider_id,') && sql.includes('r.lat AS restaurant_lat')) {
      const order = state.orders.get(params[0]);
      if (!order) return { rows: [] };
      const rest = state.restaurants.get(order.restaurant_id);
      return {
        rows: [
          {
            ...order,
            restaurant_lat: rest.lat,
            restaurant_lng: rest.lng,
          },
        ],
      };
    }

    if (sql === 'SELECT id, status, rider_id FROM orders WHERE id = $1 FOR UPDATE') {
      const order = state.orders.get(params[0]);
      return { rows: order ? [{ id: order.id, status: order.status, rider_id: order.rider_id }] : [] };
    }

    if (sql === "SELECT id FROM dispatch_offers WHERE order_id = $1 AND status = 'PENDING' AND expires_at > NOW() LIMIT 1") {
      return { rows: [] };
    }

    if (sql.startsWith('SELECT id, rider_id, delivery_lat, delivery_lng FROM orders WHERE rider_id = ANY')) {
      const set = new Set(params[0]);
      const rows = [];
      for (const order of state.orders.values()) {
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

    if (sql.includes('JOIN unnest($1::uuid[]) WITH ORDINALITY AS c(id, ord)')) {
      const [candidateIds] = params;
      for (const id of candidateIds) {
        const u = state.users.get(id);
        if (u && u.role === 'rider' && u.active_order_count < u.capacity) {
          return { rows: [{ id: u.id }] };
        }
      }
      return { rows: [] };
    }

    if (sql.startsWith('INSERT INTO dispatch_offers (')) {
      const offer = {
        id: crypto.randomUUID(),
        order_id: params[0],
        rider_id: params[1],
        status: 'PENDING',
        expires_at: new Date(Date.now() + Number(params[2])).toISOString(),
        created_at: nowIso,
      };
      state.dispatchOffers.set(offer.id, offer);
      return { rows: [offer] };
    }

    if (sql.startsWith('INSERT INTO order_events (')) {
      const event = {
        order_id: params[0],
        from_status: 'READY',
        to_status: 'READY',
        actor_id: params[1],
        metadata: JSON.parse(params[2]),
        created_at: nowIso,
      };
      state.orderEvents.push(event);
      return { rows: [event] };
    }

    throw new Error(`Unsupported SQL in Day 5 bonus test DB: ${sql}`);
  }

  return {
    state,
    reset,
    query,
    withTransaction: async (cb) => cb({ query }),
  };
}

const fakeRedis = createFakeRedis();
const fakeDb = createFakeDb();
const mockScheduleOfferExpiry = vi.fn().mockResolvedValue({ id: 'exp-1' });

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
  createBullConnection: vi.fn(),
  connectRedis: vi.fn(),
  closeRedis: vi.fn(),
}));

vi.mock('../src/modules/dispatch/dispatch.queue.js', () => ({
  DISPATCH_QUEUE_NAME: 'tomato-dispatch',
  DISPATCH_JOBS: { DISPATCH_ORDER: 'dispatch-order', EXPIRE_OFFER: 'expire-offer' },
  getDispatchQueue: vi.fn(),
  enqueueDispatch: vi.fn().mockResolvedValue({ id: 'job-1' }),
  scheduleOfferExpiry: mockScheduleOfferExpiry,
  closeDispatchQueue: vi.fn(),
}));

const { default: app } = await import('../src/app.js');
const { dispatchOrder } = await import('../src/modules/dispatch/dispatch.service.js');
const { computeSurgeMultiplier, computeDispatchPriority } = await import(
  '../src/modules/dispatch/surge.service.js'
);
const { createRateLimiter } = await import('../src/middleware/rateLimit.js');
const { errorHandler } = await import('../src/middleware/errorHandler.js');

describe('Day 5 Bonus Features: Batching, Surge & Sliding-Window Rate Limiting', () => {
  beforeEach(() => {
    fakeRedis.reset();
    fakeDb.reset();
    mockScheduleOfferExpiry.mockClear();
  });

  it('Bonus A: route-aware batching prefers aligned 1-order rider over closer idle rider and logs metadata', async () => {
    const restId = crypto.randomUUID();
    const riderAlignedId = crypto.randomUUID();
    const riderIdleId = crypto.randomUUID();
    const existingOrderId = crypto.randomUUID();
    const newOrderId = crypto.randomUUID();

    // Restaurant at (12.9716, 77.5946)
    fakeDb.state.restaurants.set(restId, { id: restId, lat: 12.9716, lng: 77.5946 });

    // Aligned rider has 1 active order (capacity 2) ~2.0 km from restaurant (0.018 deg lat ≈ 2.0 km).
    // Discounted effective distance = 2.0 * 0.65 = 1.3 km.
    fakeDb.state.users.set(riderAlignedId, {
      id: riderAlignedId,
      role: 'rider',
      capacity: 2,
      active_order_count: 1,
    });
    fakeRedis.geo.set(riderAlignedId, { lat: 12.9896, lng: 77.5946 });
    fakeRedis.kv.set(`rider:heartbeat:${riderAlignedId}`, JSON.stringify({ lat: 12.9896, lng: 77.5946 }));

    // Idle rider is closer at ~1.5 km (0.0135 deg lat ≈ 1.5 km).
    fakeDb.state.users.set(riderIdleId, {
      id: riderIdleId,
      role: 'rider',
      capacity: 2,
      active_order_count: 0,
    });
    fakeRedis.geo.set(riderIdleId, { lat: 12.9851, lng: 77.5946 });
    fakeRedis.kv.set(`rider:heartbeat:${riderIdleId}`, JSON.stringify({ lat: 12.9851, lng: 77.5946 }));

    // Existing order delivers within ~0.5 km of new order dropoff.
    fakeDb.state.orders.set(existingOrderId, {
      id: existingOrderId,
      restaurant_id: restId,
      rider_id: riderAlignedId,
      status: 'PICKED_UP',
      total: '20.00',
      delivery_lat: 12.995,
      delivery_lng: 77.605,
    });
    fakeDb.state.orders.set(newOrderId, {
      id: newOrderId,
      restaurant_id: restId,
      rider_id: null,
      status: 'READY',
      total: '35.00',
      delivery_lat: 12.998,
      delivery_lng: 77.607,
    });

    const result = await dispatchOrder({ orderId: newOrderId, surgeMultiplier: 1.25 });

    expect(result.matched).toBe(true);
    expect(result.riderId).toBe(riderAlignedId);
    expect(result.batched).toBe(true);
    expect(result.pairedOrderId).toBe(existingOrderId);

    const event = fakeDb.state.orderEvents.find((e) => e.order_id === newOrderId);
    expect(event.metadata.batched).toBe(true);
    expect(event.metadata.paired_order_id).toBe(existingOrderId);
    expect(event.metadata.surge_multiplier).toBe(1.25);
    // Must not alter order total.
    expect(fakeDb.state.orders.get(newOrderId).total).toBe('35.00');

    // Negative check: move existing order's dropoff >2.5km away -> idle rider wins!
    fakeDb.state.orders.get(existingOrderId).delivery_lat = 13.05;
    fakeDb.state.orders.get(existingOrderId).delivery_lng = 77.65;
    const unalignedOrderId = crypto.randomUUID();
    fakeDb.state.orders.set(unalignedOrderId, {
      id: unalignedOrderId,
      restaurant_id: restId,
      rider_id: null,
      status: 'READY',
      total: '25.00',
      delivery_lat: 12.998,
      delivery_lng: 77.607,
    });

    const res2 = await dispatchOrder({ orderId: unalignedOrderId, surgeMultiplier: 1.0 });
    expect(res2.matched).toBe(true);
    expect(res2.riderId).toBe(riderIdleId);
    expect(res2.batched).toBe(false);
  });

  it('Bonus B: computes surge thresholds, exposes GET /api/dispatch/surge, and prioritizes waiting/surge jobs', async () => {
    expect(computeSurgeMultiplier(0.5)).toEqual({ surge_multiplier: 1.0, level: 'NORMAL' });
    expect(computeSurgeMultiplier(1.2)).toEqual({ surge_multiplier: 1.25, level: 'ELEVATED' });
    expect(computeSurgeMultiplier(2.0)).toEqual({ surge_multiplier: 1.5, level: 'HIGH_SURGE' });

    expect(computeDispatchPriority({ surgeMultiplier: 1.5 })).toBeLessThan(
      computeDispatchPriority({ surgeMultiplier: 1.0 }),
    );
    expect(computeDispatchPriority({ surgeMultiplier: 1.0, attempt: 3 })).toBeLessThan(
      computeDispatchPriority({ surgeMultiplier: 1.0, attempt: 1 }),
    );

    // 2 online riders, 5 active demand orders -> ratio 2.5 -> 1.5x HIGH_SURGE.
    fakeRedis.kv.set('rider:heartbeat:r1', '{}');
    fakeRedis.kv.set('rider:heartbeat:r2', '{}');
    fakeDb.state.activeDemandOverride = 5;

    const res = await request(app).get('/api/dispatch/surge');
    expect(res.status).toBe(200);
    expect(res.body.surge_multiplier).toBe(1.5);
    expect(res.body.level).toBe('HIGH_SURGE');
    expect(res.body.active_demand).toBe(5);
    expect(res.body.online_riders).toBe(2);
    expect(res.body.computed_at).toBeTruthy();
  });

  it('Bonus C: Redis sliding-window rate limiter enforces 429 RATE_LIMITED with X-RateLimit-* headers and exempts eval/health/webhook', async () => {
    const miniApp = express();
    miniApp.get(
      '/limited',
      createRateLimiter({ max: 3, windowMs: 10_000, keyPrefix: 'rl:test', keyGenerator: () => 'u1' }),
      (_req, res) => res.status(200).json({ ok: true }),
    );
    miniApp.use(errorHandler);

    const r1 = await request(miniApp).get('/limited');
    expect(r1.status).toBe(200);
    expect(r1.headers['x-ratelimit-limit']).toBe('3');
    expect(r1.headers['x-ratelimit-remaining']).toBe('2');
    expect(r1.headers['x-ratelimit-reset']).toBeTruthy();

    const r2 = await request(miniApp).get('/limited');
    expect(r2.status).toBe(200);
    expect(r2.headers['x-ratelimit-remaining']).toBe('1');

    const r3 = await request(miniApp).get('/limited');
    expect(r3.status).toBe(200);
    expect(r3.headers['x-ratelimit-remaining']).toBe('0');

    const r4 = await request(miniApp).get('/limited');
    expect(r4.status).toBe(429);
    expect(r4.headers['x-ratelimit-limit']).toBe('3');
    expect(r4.headers['x-ratelimit-remaining']).toBe('0');
    expect(r4.headers['retry-after']).toBe('10');
    expect(r4.body.error.code).toBe('RATE_LIMITED');

    // Verify /health and /api/payments/webhook remain exempt from rate limiting.
    const healthRes = await request(app).get('/health');
    expect(healthRes.headers['x-ratelimit-limit']).toBeUndefined();
    const webhookRes = await request(app).post('/api/payments/webhook').send({});
    expect(webhookRes.headers['x-ratelimit-limit']).toBeUndefined();
  });
});
