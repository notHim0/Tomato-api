/**
 * Expanding search radii (km) for Redis `GEOSEARCH`.
 */
export const SEARCH_RADII_KM = Object.freeze([3, 6, 12]);

/**
 * Find the nearest eligible online rider for an order, create a 30-second
 * PENDING offer in `dispatch_offers`, and schedule a delayed expiry job.
 *
 * @param {{ orderId: string, excludedRiderIds?: string[], attempt?: number }} data
 * @returns {Promise<{ matched: boolean, offerId?: string, riderId?: string, reason?: string }>}
 */
export async function dispatchOrder(data) {
  // TODO(M4): Implement async nearest-rider matching:
  // 1. Load order (`status`, `rider_id`, restaurant `lat`/`lng`).
  //    Exit early if order is missing, already assigned (`rider_id IS NOT NULL`), or not `READY`.
  // 2. For each radius in SEARCH_RADII_KM:
  //    - Call `redis.geosearch(REDIS_KEYS.RIDERS_GEO, 'FROMLONLAT', lng, lat, 'BYRADIUS', radius, 'km', 'ASC')`.
  //    - Filter out `excludedRiderIds`.
  //    - Batch-check liveness with `redis.mget(candidateIds.map(REDIS_KEYS.riderHeartbeat))` (ignore expired >60s).
  //    - Query Postgres for eligible candidates where `role = 'rider' AND active_order_count < capacity`
  //      and no prior offer exists for this order.
  //    - Pick the nearest eligible rider.
  // 3. Insert `dispatch_offers` row with `status = 'PENDING'`, `expires_at = NOW() + interval '30 seconds'`
  //    (guard against `idx_one_pending_offer_per_order_rider`).
  // 4. Call `scheduleOfferExpiry(offer.id, orderId, riderId)`.
  // 5. If no rider found, record metadata in `order_events` and optionally schedule a retry/backoff
  //    (powers AI support delay reason `DISPATCH_NO_RIDER_AVAILABLE` in M7).
  console.log(`[dispatch] TODO(M4) dispatch-order stub invoked for order=${data?.orderId}`);
  return { matched: false, reason: 'NOT_IMPLEMENTED' };
}

/**
 * Expire a PENDING dispatch offer after 30 seconds and cascade re-dispatch
 * to the next nearest eligible rider.
 *
 * @param {{ offerId: string, orderId: string, riderId: string }} data
 * @returns {Promise<{ expired: boolean, reason?: string }>}
 */
export async function expireOffer(data) {
  // TODO(M4): Implement idempotent timeout cascade:
  // 1. Run conditional update:
  //    `UPDATE dispatch_offers SET status = 'EXPIRED' WHERE id = $1 AND status = 'PENDING' RETURNING id, order_id, rider_id`.
  // 2. If 0 rows updated -> offer was already accepted/cancelled/expired; return `{ expired: false }` (safe no-op).
  // 3. Collect all previously offered rider IDs for `orderId` from `dispatch_offers`.
  // 4. Call `enqueueDispatch(orderId, { excludedRiderIds })` to offer the next nearest rider.
  console.log(`[dispatch] TODO(M4) expire-offer stub invoked for offer=${data?.offerId}`);
  return { expired: false, reason: 'NOT_IMPLEMENTED' };
}
