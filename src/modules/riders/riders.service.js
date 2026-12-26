import { AppError } from '../../middleware/errorHandler.js';

/**
 * Ingest a 5-second rider GPS ping into Redis GEO and refresh 60-second heartbeat TTL.
 * PostgreSQL MUST NOT be written to on GPS pings.
 *
 * @param {{ riderId: string, actor: { id: string, role: string }, lat: number, lng: number }} _params
 * @returns {Promise<{ ok: boolean, rider_id: string, lat: number, lng: number, updated_at: string }>}
 */
export async function recordRiderLocation(_params) {
  // TODO(M3 / M6):
  // 1. Verify actor.role === 'admin' || actor.id === riderId (403 otherwise).
  // 2. Execute single pipelined Redis write:
  //    - `GEOADD riders:geo <lng> <lat> <riderId>`  (NOTE: lng before lat!)
  //    - `SET rider:heartbeat:<riderId> <JSON{lat,lng,ts}> EX <RIDER_HEARTBEAT_TTL_SECONDS>`
  // 3. Read `SMEMBERS rider:active_orders:<riderId>`; for each active order, compute dynamic
  //    Haversine ETA via `estimateEtaSeconds` and publish tracking event via trackingService (M6).
  throw new AppError(501, 'NOT_IMPLEMENTED', 'POST /api/riders/:id/location is not implemented yet');
}

/**
 * Fetch active unexpired PENDING dispatch offers for a rider.
 * Exact caller response wrapper: `{ offers: [{ offer_id, order_id }] }`.
 *
 * @param {{ riderId: string, actor: { id: string, role: string } }} _params
 * @returns {Promise<Array<{ offer_id: string, order_id: string }>>}
 */
export async function listPendingOffers(_params) {
  // TODO(M4 / M5):
  // 1. Verify actor.role === 'admin' || actor.id === riderId (403 otherwise).
  // 2. Query `dispatch_offers` where `rider_id = $1 AND status = 'PENDING' AND expires_at > NOW()`.
  // 3. Return `rows.map((r) => ({ offer_id: r.id, order_id: r.order_id }))`.
  throw new AppError(501, 'NOT_IMPLEMENTED', 'GET /api/riders/:id/offers is not implemented yet');
}

/**
 * Atomically accept a dispatch offer while preventing double assignment,
 * capacity overrun, and acceptance of expired (>30s) offers.
 *
 * @param {{ riderId: string, offerId: string, actor: { id: string, role: string } }} _params
 * @returns {Promise<Record<string, any>>}
 */
export async function acceptDispatchOffer(_params) {
  // TODO(M5 / G1): Inside `withTransaction()`:
  // 1. Verify actor.id === riderId (403 otherwise).
  // 2. Fetch offer (`SELECT id, order_id, rider_id FROM dispatch_offers WHERE id = $1`).
  // 3. Lock in deterministic order to avoid deadlocks: `orders` row FIRST, then `users` (rider) row (`FOR UPDATE`).
  // 4. Verify offer belongs to rider, `offer.status === 'PENDING'`, and `offer.expires_at > NOW()`
  //    (if expired, mark EXPIRED and throw 409 OFFER_EXPIRED).
  // 5. Verify `order.rider_id IS NULL` and `order.status === 'READY'` (else 409 ORDER_ALREADY_ASSIGNED).
  // 6. Verify `rider.active_order_count < rider.capacity` (else 409 RIDER_CAPACITY_EXCEEDED).
  // 7. Atomically update:
  //    - `dispatch_offers` -> ACCEPTED for this offer; CANCELLED for any other PENDING offers on order_id.
  //    - `orders` -> SET `rider_id = $riderId, updated_at = NOW()`.
  //    - `users` -> SET `active_order_count = active_order_count + 1`.
  //    - Insert `order_events` audit record.
  // 8. Map Postgres unique_violation (23505) / check_violation (23514) to 409 Conflict.
  // 9. After COMMIT: `SADD rider:active_orders:<riderId> <orderId>` and publish tracking event (M6).
  throw new AppError(
    501,
    'NOT_IMPLEMENTED',
    'POST /api/riders/:id/offers/:offerId/accept is not implemented yet',
  );
}
