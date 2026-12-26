import { REDIS_KEYS, redis } from '../../config/redis.js';
import { AppError } from '../../middleware/errorHandler.js';

/**
 * In-memory registry mapping orderId -> Set of active SSE response streams.
 * @type {Map<string, Set<import('express').Response>>}
 */
const activeStreams = new Map();

/**
 * Publish a tracking/status payload to Redis Pub/Sub channel `order:track:{orderId}`.
 * Errors are logged and swallowed so callers never fail a committed HTTP response.
 *
 * @param {string} orderId
 * @param {Record<string, any>} payload
 * @returns {Promise<boolean>}
 */
export async function publishOrderUpdate(orderId, payload) {
  try {
    const channel = REDIS_KEYS.orderTrackChannel(orderId);
    const message = JSON.stringify({
      order_id: orderId,
      ...payload,
      updated_at: payload?.updated_at ?? new Date().toISOString(),
    });
    await redis.publish(channel, message);
    return true;
  } catch (err) {
    console.error(`[tracking] Failed to publish update for order ${orderId}:`, err.message);
    return false;
  }
}

export const publishOrderTrackingEvent = publishOrderUpdate;

/**
 * Initialize shared `redisSub` message listener that fans out Redis Pub/Sub messages
 * to all registered local SSE streams in `activeStreams`.
 */
export async function initTrackingSubscriber() {
  // TODO(M6): Attach `redisSub.on('message', (channel, message) => ...)` once on startup,
  // extract `orderId` from `order:track:{orderId}`, and write `data: ${message}\n\n` to each response.
}

/**
 * Register a client SSE stream for `GET /api/orders/:id/track`.
 *
 * @param {{
 *   orderId: string,
 *   actor: { id: string, role: string },
 *   req: import('express').Request,
 *   res: import('express').Response,
 * }} _params
 */
export async function openTrackingStream(_params) {
  // TODO(M6):
  // 1. Verify order exists and belongs to actor (customer owner or admin); 404/403 otherwise.
  // 2. Set SSE headers:
  //    - Content-Type: text/event-stream
  //    - Cache-Control: no-cache
  //    - Connection: keep-alive
  //    - X-Accel-Buffering: no
  //    and call `res.flushHeaders()`.
  // 3. Emit initial snapshot event (current status, rider heartbeat coords, dynamic Haversine ETA).
  // 4. Register `res` in `activeStreams` and `redisSub.subscribe(REDIS_KEYS.orderTrackChannel(orderId))`
  //    when first listener joins for that order.
  // 5. Send periodic `: heartbeat\n\n` comments to keep proxies alive.
  // 6. On `req.on('close', ...)`, remove stream, clear heartbeat timer, and `unsubscribe` when set empties.
  throw new AppError(501, 'NOT_IMPLEMENTED', 'GET /api/orders/:id/track is not implemented yet');
}

/**
 * Close all open SSE streams during graceful shutdown.
 */
export function closeAllTrackingStreams() {
  for (const streams of activeStreams.values()) {
    for (const res of streams) {
      try {
        res.end();
      } catch {
        // Ignore already-closed stream errors during shutdown.
      }
    }
  }
  activeStreams.clear();
}
