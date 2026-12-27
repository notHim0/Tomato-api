import { query, withTransaction } from '../../config/db.js';
import { env } from '../../config/env.js';
import { getOnlineNearbyRiders } from '../riders/riders.service.js';
import { enqueueDispatch, scheduleOfferExpiry } from './dispatch.queue.js';

/**
 * Expanding search radii (km) for Redis `GEOSEARCH`.
 */
export const SEARCH_RADII_KM = Object.freeze([3, 6, 15, 50]);
export const MAX_DISPATCH_ATTEMPTS = 40;
export const NO_RIDER_BACKOFF_MS = 1_500;
const NEARBY_LIMIT = 50;

/**
 * Find the nearest eligible online rider for a READY order, create an expiring
 * PENDING offer inside a transaction (`FOR UPDATE SKIP LOCKED`), and schedule
 * a delayed expiry job post-commit.
 *
 * @param {{ orderId: string, excludedRiderIds?: string[], attempt?: number }} data
 * @returns {Promise<{ matched: boolean, offerId?: string, riderId?: string, reason?: string, attempt?: number }>}
 */
export async function dispatchOrder({ orderId, excludedRiderIds = [], attempt = 1 }) {
  const orderInfoResult = await query(
    `SELECT o.id, o.status, o.rider_id, r.lat AS restaurant_lat, r.lng AS restaurant_lng
     FROM orders o
     JOIN restaurants r ON r.id = o.restaurant_id
     WHERE o.id = $1`,
    [orderId],
  );

  if (orderInfoResult.rows.length === 0) {
    return { matched: false, reason: 'ORDER_NOT_FOUND' };
  }

  const orderInfo = orderInfoResult.rows[0];
  if (orderInfo.status !== 'READY' || orderInfo.rider_id !== null) {
    return { matched: false, reason: 'ORDER_NOT_DISPATCHABLE' };
  }

  const restaurantLat = Number(orderInfo.restaurant_lat);
  const restaurantLng = Number(orderInfo.restaurant_lng);
  const excludedSet = new Set(excludedRiderIds);
  const testedCandidateIds = new Set();

  for (const radiusKm of SEARCH_RADII_KM) {
    const { online } = await getOnlineNearbyRiders(
      restaurantLat,
      restaurantLng,
      radiusKm,
      NEARBY_LIMIT,
    );

    const candidateIds = online
      .map((entry) => entry.riderId)
      .filter((id) => !excludedSet.has(id) && !testedCandidateIds.has(id));

    if (candidateIds.length === 0) {
      continue;
    }

    for (const id of candidateIds) {
      testedCandidateIds.add(id);
    }

    let txResult;
    try {
      txResult = await withTransaction(async (client) => {
        const orderLock = await client.query(
          'SELECT id, status, rider_id FROM orders WHERE id = $1 FOR UPDATE',
          [orderId],
        );
        if (orderLock.rows.length === 0) {
          return { stop: true, reason: 'ORDER_NOT_FOUND' };
        }
        const lockedOrder = orderLock.rows[0];
        if (lockedOrder.status !== 'READY' || lockedOrder.rider_id !== null) {
          return { stop: true, reason: 'ORDER_NOT_DISPATCHABLE' };
        }

        const existingPending = await client.query(
          `SELECT id FROM dispatch_offers
           WHERE order_id = $1 AND status = 'PENDING' AND expires_at > NOW()
           LIMIT 1`,
          [orderId],
        );
        if (existingPending.rows.length > 0) {
          return { stop: true, reason: 'PENDING_OFFER_EXISTS' };
        }

        const candidateResult = await client.query(
          `SELECT u.id
           FROM users u
           JOIN unnest($1::uuid[]) WITH ORDINALITY AS c(id, ord) ON u.id = c.id
           WHERE u.role = 'rider'
             AND u.active_order_count + (
               SELECT COUNT(*)
               FROM dispatch_offers d
               WHERE d.rider_id = u.id
                 AND d.status = 'PENDING'
                 AND d.expires_at > NOW()
             ) < u.capacity
             AND NOT EXISTS (
               SELECT 1
               FROM dispatch_offers d2
               WHERE d2.order_id = $2
                 AND d2.rider_id = u.id
                 AND d2.status IN ('PENDING', 'DECLINED', 'EXPIRED')
             )
           ORDER BY c.ord ASC
           LIMIT 1
           FOR UPDATE OF u SKIP LOCKED`,
          [candidateIds, orderId],
        );

        if (candidateResult.rows.length === 0) {
          return { stop: false, reason: 'NO_CANDIDATE_IN_RADIUS' };
        }

        const selectedRiderId = candidateResult.rows[0].id;
        const { rows: offerRows } = await client.query(
          `INSERT INTO dispatch_offers (order_id, rider_id, status, expires_at)
           VALUES ($1, $2, 'PENDING', NOW() + ($3 * INTERVAL '1 millisecond'))
           RETURNING *`,
          [orderId, selectedRiderId, env.OFFER_TIMEOUT_MS],
        );

        return {
          stop: true,
          matched: true,
          offer: offerRows[0],
        };
      });
    } catch (err) {
      if (err?.code === '23505') {
        return { matched: false, reason: 'OFFER_CONFLICT' };
      }
      throw err;
    }

    if (txResult.matched) {
      await scheduleOfferExpiry(txResult.offer.id, orderId, txResult.offer.rider_id);
      return {
        matched: true,
        offerId: txResult.offer.id,
        riderId: txResult.offer.rider_id,
      };
    }

    if (txResult.stop) {
      return { matched: false, reason: txResult.reason };
    }
  }

  // No eligible online rider available right now — retry with short backoff.
  if (attempt < MAX_DISPATCH_ATTEMPTS) {
    // Clear excludedRiderIds on retry cycles so orders are not stranded when riders free up.
    const nextExcluded = excludedRiderIds.length > 0 ? [] : excludedRiderIds;
    await enqueueDispatch(orderId, {
      excludedRiderIds: nextExcluded,
      attempt: attempt + 1,
      delayMs: NO_RIDER_BACKOFF_MS,
    });
    return { matched: false, reason: 'NO_ELIGIBLE_RIDER_REQUEUED', attempt };
  }

  return { matched: false, reason: 'MAX_ATTEMPTS_REACHED', attempt };
}

/**
 * Expire a PENDING dispatch offer atomically and cascade immediately to the next
 * nearest eligible rider if the order is still READY and unassigned.
 *
 * @param {{ offerId: string, orderId: string, riderId: string }} data
 * @returns {Promise<{ expired: boolean, cascaded?: boolean, orderId?: string, riderId?: string, reason?: string }>}
 */
export async function expireOffer({ offerId, orderId, riderId }) {
  const { rows } = await query(
    `UPDATE dispatch_offers
     SET status = 'EXPIRED'
     WHERE id = $1 AND status = 'PENDING'
     RETURNING id, order_id, rider_id`,
    [offerId],
  );

  if (rows.length === 0) {
    return { expired: false, reason: 'ALREADY_RESOLVED' };
  }

  const expiredOffer = rows[0];
  const targetOrderId = expiredOffer.order_id ?? orderId;
  const expiredRiderId = expiredOffer.rider_id ?? riderId;

  const orderResult = await query(
    'SELECT id, status, rider_id FROM orders WHERE id = $1',
    [targetOrderId],
  );
  if (orderResult.rows.length === 0) {
    return { expired: true, cascaded: false, orderId: targetOrderId, riderId: expiredRiderId };
  }

  const order = orderResult.rows[0];
  if (order.status === 'READY' && order.rider_id === null) {
    const excludedResult = await query(
      `SELECT DISTINCT rider_id
       FROM dispatch_offers
       WHERE order_id = $1 AND status IN ('EXPIRED', 'DECLINED')`,
      [targetOrderId],
    );
    const excludedSet = new Set(excludedResult.rows.map((r) => r.rider_id));
    excludedSet.add(expiredRiderId);

    await enqueueDispatch(targetOrderId, {
      excludedRiderIds: [...excludedSet],
    });

    return { expired: true, cascaded: true, orderId: targetOrderId, riderId: expiredRiderId };
  }

  return { expired: true, cascaded: false, orderId: targetOrderId, riderId: expiredRiderId };
}
