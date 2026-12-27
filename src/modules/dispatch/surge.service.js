import { query } from '../../config/db.js';
import { redis } from '../../config/redis.js';
import { logger } from '../../utils/logger.js';

export const SURGE_LEVELS = Object.freeze({
  NORMAL: 'NORMAL',
  ELEVATED: 'ELEVATED',
  HIGH_SURGE: 'HIGH_SURGE',
});

/**
 * Pure threshold mapper from demand/supply ratio to surge multiplier and level.
 * @param {number} ratio
 * @returns {{ surge_multiplier: number, level: 'NORMAL'|'ELEVATED'|'HIGH_SURGE' }}
 */
export function computeSurgeMultiplier(ratio) {
  if (!Number.isFinite(ratio) || ratio < 1.2) {
    return { surge_multiplier: 1.0, level: SURGE_LEVELS.NORMAL };
  }
  if (ratio < 2.0) {
    return { surge_multiplier: 1.25, level: SURGE_LEVELS.ELEVATED };
  }
  return { surge_multiplier: 1.5, level: SURGE_LEVELS.HIGH_SURGE };
}

/**
 * Compute BullMQ job priority (lower integer = higher priority, min 1).
 * Re-dispatched/waiting orders and high-surge orders receive higher priority.
 *
 * @param {{ surgeMultiplier?: number, attempt?: number, excludedCount?: number }} params
 * @returns {number}
 */
export function computeDispatchPriority({
  surgeMultiplier = 1.0,
  attempt = 1,
  excludedCount = 0,
} = {}) {
  let base = 10;
  if (surgeMultiplier >= 1.5) {
    base = 2;
  } else if (surgeMultiplier >= 1.25) {
    base = 5;
  }

  const waitBoost = Math.min(Math.max(0, attempt - 1) + Math.max(0, excludedCount), 8);
  return Math.max(1, base - waitBoost);
}

/**
 * Count online riders via non-blocking Redis `SCAN` over `rider:heartbeat:*`.
 * @returns {Promise<number>}
 */
export async function countOnlineRiders() {
  if (typeof redis.scan !== 'function') {
    return 0;
  }

  try {
    let cursor = '0';
    let count = 0;

    do {
      const [nextCursor, keys] = await redis.scan(cursor, 'MATCH', 'rider:heartbeat:*', 'COUNT', 200);
      cursor = String(nextCursor);
      if (Array.isArray(keys)) {
        count += keys.length;
      }
    } while (cursor !== '0');

    return count;
  } catch (err) {
    logger.error('surge', 'Failed to scan online rider heartbeats', { error: err.message });
    return 0;
  }
}

/**
 * Compute the live city surge snapshot from PostgreSQL active demand and Redis online riders.
 * @returns {Promise<{
 *   surge_multiplier: number,
 *   level: 'NORMAL'|'ELEVATED'|'HIGH_SURGE',
 *   active_demand: number,
 *   online_riders: number,
 *   computed_at: string,
 * }>}
 */
export async function getLiveSurgeSnapshot() {
  const [demandResult, onlineRiders] = await Promise.all([
    query(
      `SELECT COUNT(*)::int AS active_demand
       FROM orders
       WHERE (status = 'READY' AND rider_id IS NULL)
          OR created_at >= NOW() - INTERVAL '10 minutes'`,
    ),
    countOnlineRiders(),
  ]);

  const activeDemand = Number(demandResult.rows?.[0]?.active_demand ?? 0);
  const ratio = activeDemand / Math.max(onlineRiders, 1);
  const { surge_multiplier, level } = computeSurgeMultiplier(ratio);

  return {
    surge_multiplier,
    level,
    active_demand: activeDemand,
    online_riders: onlineRiders,
    computed_at: new Date().toISOString(),
  };
}
