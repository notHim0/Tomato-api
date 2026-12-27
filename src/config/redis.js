import Redis from 'ioredis';
import { env } from './env.js';
import { logger } from '../utils/logger.js';

const redisTls = env.REDIS_URL.startsWith('rediss://') ? { rejectUnauthorized: false } : undefined;

const managedClients = [];

/**
 * Attach safe error logging so transient Redis disconnects do not crash the process.
 * @param {Redis} client
 * @param {string} label
 * @returns {Redis}
 */
function attachClientListeners(client, label) {
  client.on('error', (err) => {
    logger.error(`redis:${label}`, 'Redis client error', { error: err.message });
  });
  return client;
}

/**
 * Build a dedicated ioredis client.
 * @param {string} label
 * @param {import('ioredis').RedisOptions} [options]
 * @returns {Redis}
 */
function createRedisClient(label, options = {}) {
  const client = new Redis(env.REDIS_URL, {
    lazyConnect: true,
    tls: redisTls,
    ...options,
  });
  attachClientListeners(client, label);
  managedClients.push({ label, client });
  return client;
}

/**
 * Redis key & channel naming conventions shared across modules.
 */
export const REDIS_KEYS = Object.freeze({
  RIDERS_GEO: 'riders:geo',
  riderHeartbeat: (riderId) => `rider:heartbeat:${riderId}`,
  riderActiveOrders: (riderId) => `rider:active_orders:${riderId}`,
  orderTrackChannel: (orderId) => `order:track:${orderId}`,
});

/**
 * Client 1: General-purpose Redis commands
 * (`GEOADD`, `GEOSEARCH`, `SET EX 60`, `MGET`, `SADD`/`SREM`, `PUBLISH`).
 */
export const redis = createRedisClient('general', {
  maxRetriesPerRequest: 3,
});

/**
 * Client 2: Dedicated Pub/Sub subscriber for SSE live order tracking.
 * A Redis client in subscribe mode cannot execute regular commands.
 */
export const redisSub = createRedisClient('subscriber', {
  maxRetriesPerRequest: null,
});

/**
 * Client 3: Dedicated BullMQ queue connection.
 * BullMQ strictly requires `maxRetriesPerRequest: null`.
 */
export const bullConnection = createRedisClient('bullmq', {
  maxRetriesPerRequest: null,
  enableReadyCheck: false,
});

/**
 * Create an additional BullMQ-compatible connection (e.g. for blocking Worker commands).
 * Tracked for graceful shutdown automatically.
 * @param {string} [label='bullmq-worker']
 * @returns {Redis}
 */
export function createBullConnection(label = 'bullmq-worker') {
  return createRedisClient(label, {
    maxRetriesPerRequest: null,
    enableReadyCheck: false,
  });
}

/**
 * Eagerly open the core Redis connections on server startup.
 */
export async function connectRedis() {
  const targets = [redis, redisSub, bullConnection];
  await Promise.all(
    targets.map(async (client) => {
      if (client.status === 'wait') {
        await client.connect();
      }
    }),
  );
}

const HEALTH_CHECK_TIMEOUT_MS = 2_500;

/**
 * Lightweight connectivity check used by GET /health.
 * Bounded to < 2.5s so Render's 5-second health probe never flakes.
 * @returns {Promise<{ ok: boolean, latencyMs: number, error?: string }>}
 */
export async function checkRedisHealth() {
  const start = Date.now();
  let timer;
  try {
    const pong = await Promise.race([
      redis.ping(),
      new Promise((_, reject) => {
        timer = setTimeout(
          () => reject(new Error('Redis health check timed out')),
          HEALTH_CHECK_TIMEOUT_MS,
        );
        timer.unref?.();
      }),
    ]);
    return { ok: pong === 'PONG', latencyMs: Date.now() - start };
  } catch (err) {
    return { ok: false, latencyMs: Date.now() - start, error: err.message };
  } finally {
    clearTimeout(timer);
  }
}

/**
 * Gracefully close every Redis client managed by this module.
 */
export async function closeRedis() {
  await Promise.allSettled(
    managedClients.map(async ({ client }) => {
      if (client.status === 'wait' || client.status === 'end' || client.status === 'close') {
        client.disconnect();
        return;
      }
      try {
        await client.quit();
      } catch {
        client.disconnect();
      }
    }),
  );
}
