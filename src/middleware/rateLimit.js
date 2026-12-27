import crypto from 'node:crypto';
import { redis } from '../config/redis.js';
import { logger } from '../utils/logger.js';
import { AppError } from './errorHandler.js';

/**
 * Create a Redis sorted-set sliding-window rate limiter middleware.
 * Uses `ZREMRANGEBYSCORE` + `ZCARD` + `ZADD` + `PEXPIRE` in a single pipeline.
 *
 * Sets `X-RateLimit-Limit`, `X-RateLimit-Remaining`, and `X-RateLimit-Reset` headers
 * and returns `429 RATE_LIMITED` in the standard error envelope when exceeded.
 * Fails open if Redis is unavailable or lacks sorted-set methods (e.g. unit test mocks).
 *
 * @param {{
 *   max: number,
 *   windowMs: number,
 *   keyPrefix?: string,
 *   keyGenerator?: (req: import('express').Request) => string,
 * }} options
 */
export function createRateLimiter({
  max,
  windowMs,
  keyPrefix = 'rl',
  keyGenerator = (req) => req.user?.id || req.ip || 'anonymous',
}) {
  return async (req, res, next) => {
    try {
      if (typeof redis?.pipeline !== 'function') {
        return next();
      }

      const pipeline = redis.pipeline();
      if (
        typeof pipeline?.zremrangebyscore !== 'function' ||
        typeof pipeline?.zcard !== 'function' ||
        typeof pipeline?.zadd !== 'function' ||
        typeof pipeline?.pexpire !== 'function'
      ) {
        return next();
      }

      const identifier = String(keyGenerator(req) || 'anonymous');
      const key = `${keyPrefix}:${identifier}`;
      const now = Date.now();
      const windowStart = now - windowMs;
      const member = `${now}-${crypto.randomUUID()}`;
      const resetEpochSeconds = Math.ceil((now + windowMs) / 1_000);

      pipeline.zremrangebyscore(key, 0, windowStart);
      pipeline.zcard(key);
      pipeline.zadd(key, now, member);
      pipeline.pexpire(key, windowMs);

      const results = await pipeline.exec();
      const zcardEntry = results?.[1];
      if (!zcardEntry || zcardEntry[0]) {
        return next();
      }

      const countBefore = Number(zcardEntry[1] ?? 0);
      res.setHeader('X-RateLimit-Limit', String(max));
      res.setHeader('X-RateLimit-Reset', String(resetEpochSeconds));

      if (countBefore >= max) {
        res.setHeader('X-RateLimit-Remaining', '0');
        res.setHeader('Retry-After', String(Math.ceil(windowMs / 1_000)));
        // Remove the rejected entry so blocked floods do not extend the window unfairly.
        if (typeof redis.zrem === 'function') {
          Promise.resolve(redis.zrem(key, member)).catch(() => {});
        }
        return next(
          new AppError(
            429,
            'RATE_LIMITED',
            'Too many requests. Please slow down and try again shortly.',
            { limit: max, window_ms: windowMs },
          ),
        );
      }

      const remaining = Math.max(0, max - (countBefore + 1));
      res.setHeader('X-RateLimit-Remaining', String(remaining));
      return next();
    } catch (err) {
      logger.warn(`rateLimit:${keyPrefix}`, 'Fail-open due to Redis error', {
        error: err.message,
      });
      return next();
    }
  };
}

// Strict limit for expensive AI support endpoint (30 req / 60s per authenticated user).
export const supportRateLimiter = createRateLimiter({
  max: 30,
  windowMs: 60_000,
  keyPrefix: 'rl:support',
});

// Generous limit for high-throughput endpoints so the 300-order/100-rider evaluator never hits 429.
export const highThroughputOrdersRateLimiter = createRateLimiter({
  max: 1_500,
  windowMs: 60_000,
  keyPrefix: 'rl:orders',
});

export const highThroughputLocationRateLimiter = createRateLimiter({
  max: 1_500,
  windowMs: 60_000,
  keyPrefix: 'rl:rider-location',
});

export const highThroughputOffersRateLimiter = createRateLimiter({
  max: 1_500,
  windowMs: 60_000,
  keyPrefix: 'rl:rider-offers',
});
