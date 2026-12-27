import { query, withTransaction } from '../../config/db.js';
import { env } from '../../config/env.js';
import { REDIS_KEYS, redis } from '../../config/redis.js';
import { ROLES } from '../../middleware/auth.js';
import { AppError } from '../../middleware/errorHandler.js';
import { logger } from '../../utils/logger.js';
import { enqueueDispatch } from '../dispatch/dispatch.queue.js';
import { serializeOrder } from '../orders/orders.service.js';
import {
  getRiderLocationFromRedis,
  publishOrderUpdate,
} from '../tracking/tracking.service.js';

/**
 * Enforce that the caller is either an admin or the target rider themselves.
 * @param {{ id: string, role: string }} actor
 * @param {string} riderId
 */
function assertSelfOrAdmin(actor, riderId) {
  if (actor.role === ROLES.ADMIN) {
    return;
  }
  if (actor.role === ROLES.RIDER && actor.id === riderId) {
    return;
  }
  throw new AppError(403, 'FORBIDDEN', 'You are not permitted to access this rider resource');
}

/**
 * Ingest a 5-second rider GPS ping into Redis GEO and refresh heartbeat TTL.
 * PostgreSQL is NEVER written to on GPS pings.
 *
 * @param {{
 *   riderId: string,
 *   actor: { id: string, role: string },
 *   lat: number,
 *   lng: number,
 *   speed?: number,
 *   heading?: number,
 * }} params
 * @returns {Promise<{ rider_id: string, lat: number, lng: number, online: true, ttl_seconds: number }>}
 */
export async function recordRiderLocation({ riderId, actor, lat, lng, speed, heading }) {
  assertSelfOrAdmin(actor, riderId);

  const updatedAt = new Date().toISOString();
  const ttlSeconds = env.RIDER_OFFLINE_TTL_SEC;
  const heartbeatPayload = JSON.stringify({
    lat,
    lng,
    ...(speed !== undefined ? { speed } : {}),
    ...(heading !== undefined ? { heading } : {}),
    updated_at: updatedAt,
  });

  // Single Redis pipeline: GEOADD takes LONGITUDE FIRST, then LATITUDE.
  const pipeline = redis.pipeline();
  pipeline.geoadd(REDIS_KEYS.RIDERS_GEO, lng, lat, riderId);
  pipeline.set(REDIS_KEYS.riderHeartbeat(riderId), heartbeatPayload, 'EX', ttlSeconds);
  const execResults = await pipeline.exec();

  if (Array.isArray(execResults)) {
    for (const [err] of execResults) {
      if (err) {
        if (err.message?.includes('invalid longitude,latitude pair')) {
          throw new AppError(400, 'INVALID_COORDINATES', err.message);
        }
        throw err;
      }
    }
  }

  // Fan out live coordinates to any active orders assigned to this rider.
  // Wrapped in try/catch so Pub/Sub errors never fail a location ping.
  try {
    const activeOrderIds = await redis.smembers(REDIS_KEYS.riderActiveOrders(riderId));
    if (Array.isArray(activeOrderIds) && activeOrderIds.length > 0) {
      const pubPipeline = redis.pipeline();
      for (const orderId of activeOrderIds) {
        const message = JSON.stringify({
          type: 'location',
          order_id: orderId,
          rider_id: riderId,
          location: { lat, lng },
          updated_at: updatedAt,
        });
        pubPipeline.publish(REDIS_KEYS.orderTrackChannel(orderId), message);
      }
      await pubPipeline.exec();
    }
  } catch (err) {
    logger.error('riders', 'Failed to publish location fanout', {
      rider_id: riderId,
      error: err.message,
    });
  }

  return {
    rider_id: riderId,
    lat,
    lng,
    online: true,
    ttl_seconds: ttlSeconds,
  };
}

/**
 * Query nearby riders via Redis GEOSEARCH, filter by live 60s heartbeat keys,
 * and lazily prune expired riders from the GEO index.
 *
 * @param {number} lat
 * @param {number} lng
 * @param {number} radiusKm
 * @param {number} [limit=50]
 * @returns {Promise<{
 *   online: Array<{ riderId: string, distanceKm: number, heartbeat: Record<string, any> | null }>,
 *   staleIds: string[],
 * }>}
 */
export async function getOnlineNearbyRiders(lat, lng, radiusKm, limit = 50) {
  const rawResults = await redis.geosearch(
    REDIS_KEYS.RIDERS_GEO,
    'FROMLONLAT',
    lng,
    lat,
    'BYRADIUS',
    radiusKm,
    'km',
    'ASC',
    'COUNT',
    limit,
    'WITHDIST',
  );

  if (!Array.isArray(rawResults) || rawResults.length === 0) {
    return { online: [], staleIds: [] };
  }

  const heartbeatKeys = rawResults.map(([riderId]) => REDIS_KEYS.riderHeartbeat(riderId));
  const mgetPipeline = redis.pipeline();
  mgetPipeline.mget(...heartbeatKeys);
  const mgetExec = await mgetPipeline.exec();

  const mgetErr = mgetExec?.[0]?.[0];
  if (mgetErr) {
    throw mgetErr;
  }
  const heartbeats = mgetExec?.[0]?.[1] ?? [];

  const online = [];
  const staleIds = [];

  for (let i = 0; i < rawResults.length; i += 1) {
    const [riderId, distanceRaw] = rawResults[i];
    const hbRaw = heartbeats[i];
    if (hbRaw) {
      let heartbeat = null;
      try {
        heartbeat = JSON.parse(hbRaw);
      } catch {
        heartbeat = null;
      }
      online.push({
        riderId,
        distanceKm: Number(distanceRaw),
        heartbeat,
      });
    } else {
      staleIds.push(riderId);
    }
  }

  // Lazily prune offline riders from riders:geo (fire-and-forget).
  if (staleIds.length > 0) {
    Promise.resolve(redis.zrem(REDIS_KEYS.RIDERS_GEO, ...staleIds)).catch((err) => {
      logger.error('riders', 'Failed to prune stale riders from geo index', {
        error: err.message,
      });
    });
  }

  return { online, staleIds };
}

/**
 * Fetch active unexpired PENDING dispatch offers for a rider.
 * Exact caller response wrapper: `{ offers: [{ offer_id, order_id, expires_at }] }`.
 *
 * @param {{ riderId: string, actor: { id: string, role: string } }} params
 * @returns {Promise<Array<{ offer_id: string, order_id: string, expires_at: string | Date }>>}
 */
export async function listPendingOffers({ riderId, actor }) {
  assertSelfOrAdmin(actor, riderId);

  const { rows } = await query(
    `SELECT id AS offer_id, order_id, expires_at
     FROM dispatch_offers
     WHERE rider_id = $1 AND status = 'PENDING' AND expires_at > NOW()
     ORDER BY created_at ASC`,
    [riderId],
  );

  return rows.map((row) => ({
    offer_id: row.offer_id,
    order_id: row.order_id,
    expires_at: row.expires_at,
  }));
}

/**
 * Atomically accept a dispatch offer while preventing deadlocks, double assignment,
 * rider capacity overrun, and late acceptance past `expires_at` (DB clock).
 *
 * Lock order (strictly global to avoid deadlocks under concurrent accept bursts):
 *   1. Read offer unlocked to learn `(order_id, rider_id)`.
 *   2. Lock `orders` row FIRST (`FOR UPDATE`).
 *   3. Lock `users` (rider) row SECOND (`FOR UPDATE`).
 *   4. Lock `dispatch_offers` row THIRD (`FOR UPDATE`).
 *
 * @param {{ riderId: string, offerId: string, actor: { id: string, role: string } }} params
 * @returns {Promise<Record<string, any>>}
 */
export async function acceptDispatchOffer({ riderId, offerId, actor }) {
  assertSelfOrAdmin(actor, riderId);

  // Unlocked lookup so we can lock rows in global deadlock-free order (order -> rider -> offer).
  const lookupResult = await query(
    'SELECT id, order_id, rider_id FROM dispatch_offers WHERE id = $1',
    [offerId],
  );
  if (lookupResult.rows.length === 0) {
    throw new AppError(404, 'OFFER_NOT_FOUND', 'Dispatch offer not found');
  }
  const offerRef = lookupResult.rows[0];
  if (offerRef.rider_id !== riderId) {
    throw new AppError(403, 'FORBIDDEN', 'This offer does not belong to the specified rider');
  }

  let outcome;
  try {
    outcome = await withTransaction(async (client) => {
      // Lock order FIRST, rider SECOND, offer THIRD.
      const orderResult = await client.query(
        'SELECT * FROM orders WHERE id = $1 FOR UPDATE',
        [offerRef.order_id],
      );
      if (orderResult.rows.length === 0) {
        throw new AppError(404, 'ORDER_NOT_FOUND', 'Order not found');
      }
      const order = orderResult.rows[0];

      const riderResult = await client.query(
        'SELECT * FROM users WHERE id = $1 FOR UPDATE',
        [riderId],
      );
      if (riderResult.rows.length === 0) {
        throw new AppError(404, 'RIDER_NOT_FOUND', 'Rider not found');
      }
      const rider = riderResult.rows[0];

      const offerResult = await client.query(
        `SELECT *, (expires_at <= NOW()) AS is_expired
         FROM dispatch_offers
         WHERE id = $1
         FOR UPDATE`,
        [offerId],
      );
      if (offerResult.rows.length === 0) {
        throw new AppError(404, 'OFFER_NOT_FOUND', 'Dispatch offer not found');
      }
      const offer = offerResult.rows[0];

      if (offer.rider_id !== riderId) {
        throw new AppError(403, 'FORBIDDEN', 'This offer does not belong to the specified rider');
      }

      // Late acceptance after timeout: DB clock is source of truth.
      if (offer.status === 'EXPIRED') {
        return { kind: 'OFFER_EXPIRED', shouldRedispatch: false, orderId: order.id };
      }

      if (offer.status === 'PENDING' && offer.is_expired === true) {
        await client.query(
          "UPDATE dispatch_offers SET status = 'EXPIRED' WHERE id = $1",
          [offerId],
        );
        return {
          kind: 'OFFER_EXPIRED',
          shouldRedispatch: order.status === 'READY' && order.rider_id === null,
          orderId: order.id,
        };
      }

      // Order already claimed or no longer READY.
      if (order.status !== 'READY' || order.rider_id !== null) {
        if (offer.status === 'PENDING') {
          await client.query(
            "UPDATE dispatch_offers SET status = 'CANCELLED' WHERE id = $1",
            [offerId],
          );
        }
        return { kind: 'ORDER_ALREADY_ASSIGNED', orderId: order.id };
      }

      if (offer.status !== 'PENDING') {
        return { kind: 'OFFER_NOT_AVAILABLE', orderId: order.id };
      }

      if (Number(rider.active_order_count) >= Number(rider.capacity)) {
        return { kind: 'RIDER_CAPACITY_EXCEEDED', orderId: order.id };
      }

      // Atomic assignment.
      await client.query(
        "UPDATE dispatch_offers SET status = 'ACCEPTED' WHERE id = $1",
        [offerId],
      );
      await client.query(
        `UPDATE dispatch_offers
         SET status = 'CANCELLED'
         WHERE order_id = $1 AND id <> $2 AND status = 'PENDING'`,
        [order.id, offerId],
      );

      const { rows: updatedOrderRows } = await client.query(
        `UPDATE orders
         SET rider_id = $1,
             updated_at = NOW()
         WHERE id = $2
         RETURNING *`,
        [riderId, order.id],
      );

      await client.query(
        `UPDATE users
         SET active_order_count = active_order_count + 1
         WHERE id = $1`,
        [riderId],
      );

      await client.query(
        `INSERT INTO order_events (order_id, from_status, to_status, actor_id, metadata)
         VALUES ($1, 'READY', 'READY', $2, $3::jsonb)`,
        [
          order.id,
          riderId,
          JSON.stringify({
            event: 'RIDER_ASSIGNED',
            offer_id: offerId,
            rider_id: riderId,
          }),
        ],
      );

      return {
        kind: 'ASSIGNED',
        order: serializeOrder(updatedOrderRows[0]),
      };
    });
  } catch (err) {
    // Defense-in-depth mapping of PostgreSQL hard concurrency invariants.
    if (err?.code === '23505') {
      throw new AppError(409, 'ORDER_ALREADY_ASSIGNED', 'Order has already been assigned');
    }
    if (err?.code === '23514') {
      throw new AppError(409, 'RIDER_CAPACITY_EXCEEDED', 'Rider has reached maximum active order capacity');
    }
    throw err;
  }

  // Handle committed non-assignment outcomes cleanly after COMMIT.
  if (outcome.kind === 'OFFER_EXPIRED') {
    if (outcome.shouldRedispatch) {
      try {
        const excludedResult = await query(
          `SELECT DISTINCT rider_id FROM dispatch_offers
           WHERE order_id = $1 AND status IN ('EXPIRED', 'DECLINED')`,
          [outcome.orderId],
        );
        const excludedRiderIds = excludedResult.rows.map((r) => r.rider_id);
        await enqueueDispatch(outcome.orderId, { excludedRiderIds });
      } catch (err) {
        logger.error('riders', 'Failed to re-dispatch order after late accept expiry', {
          order_id: outcome.orderId,
          error: err.message,
        });
      }
    }
    throw new AppError(409, 'OFFER_EXPIRED', 'Dispatch offer has expired');
  }

  if (outcome.kind === 'ORDER_ALREADY_ASSIGNED') {
    throw new AppError(409, 'ORDER_ALREADY_ASSIGNED', 'Order is no longer available for assignment');
  }

  if (outcome.kind === 'OFFER_NOT_AVAILABLE') {
    throw new AppError(409, 'OFFER_NOT_AVAILABLE', 'Dispatch offer is no longer available');
  }

  if (outcome.kind === 'RIDER_CAPACITY_EXCEEDED') {
    throw new AppError(
      409,
      'RIDER_CAPACITY_EXCEEDED',
      'Rider has reached maximum active order capacity',
    );
  }

  // Post-commit side effects for successful assignment.
  try {
    await redis.sadd(REDIS_KEYS.riderActiveOrders(riderId), outcome.order.id);
  } catch (err) {
    logger.error('riders', 'Failed to add order to rider active set', {
      order_id: outcome.order.id,
      rider_id: riderId,
      error: err.message,
    });
  }

  const liveRider = await getRiderLocationFromRedis(riderId);

  await publishOrderUpdate(outcome.order.id, {
    type: 'assignment',
    status: outcome.order.status,
    rider_id: riderId,
    rider_location: liveRider.location,
    offer_id: offerId,
    updated_at: outcome.order.updated_at,
  });

  return {
    offer_id: offerId,
    order_id: outcome.order.id,
    rider_id: riderId,
    status: 'ACCEPTED',
    order: outcome.order,
  };
}
