import { AppError } from '../../middleware/errorHandler.js';

/**
 * @typedef {Object} ActorContext
 * @property {string} id
 * @property {'customer'|'restaurant'|'rider'|'admin'} role
 */

/**
 * Create an order idempotently using `(Idempotency-Key, customerId)` and SHA-256 request hash.
 * Response body MUST include `id`, `status`, and `total`.
 *
 * @param {{ customerId: string, idempotencyKey: string, payload: Record<string, any> }} _params
 * @returns {Promise<{ statusCode: number, body: Record<string, any> }>}
 */
export async function createOrder(_params) {
  // TODO(M1): Implement idempotent order placement inside withTransaction():
  // 1. Compute SHA-256 hash of payload via hashRequestBody(payload).
  // 2. Check `idempotency_keys` for `(idempotencyKey, customerId)` (handle concurrent insert race).
  //    - Same hash  -> replay stored `status_code` and `response_body`.
  //    - Diff hash  -> throw AppError(409, 'IDEMPOTENCY_KEY_CONFLICT', ...).
  // 3. Verify `restaurant_id` exists in `restaurants`.
  // 4. Insert order with status='PLACED', payment_status='PENDING' and append `order_events` row.
  // 5. Store response snapshot in `idempotency_keys` and return `{ statusCode: 201, body: order }`.
  throw new AppError(501, 'NOT_IMPLEMENTED', 'POST /api/orders is not implemented yet');
}

/**
 * Fetch an order with ownership/assignment checks and rider metadata.
 *
 * @param {{ orderId: string, actor: ActorContext }} _params
 * @returns {Promise<Record<string, any>>}
 */
export async function getOrderById(_params) {
  // TODO(M1): Query `orders` joined with optional assigned rider info.
  // Enforce access: customer owner, restaurant owner, assigned rider, or admin.
  // Return numeric `total` along with `id`, `status`, timestamps, and rider details.
  throw new AppError(501, 'NOT_IMPLEMENTED', 'GET /api/orders/:id is not implemented yet');
}

/**
 * Transition an order along the strict state machine.
 * Enqueues a BullMQ dispatch job when transitioning to `READY`.
 *
 * @param {{ orderId: string, nextStatus: string, actor: ActorContext }} _params
 * @returns {Promise<Record<string, any>>}
 */
export async function updateOrderStatus(_params) {
  // TODO(M1 / M4 / M6): Inside withTransaction():
  // 1. Lock order row with `SELECT ... FROM orders WHERE id = $1 FOR UPDATE`.
  // 2. Enforce role authorization per transition:
  //    - PLACED -> ACCEPTED is blocked here unless triggered by verified payment webhook (M2).
  //    - ACCEPTED -> READY: restaurant owner or admin (payment_status must be PAID).
  //    - READY -> PICKED_UP: assigned rider or admin.
  //    - PICKED_UP -> DELIVERED: assigned rider or admin (decrement rider active_order_count & remove from Redis active set).
  //    - * -> CANCELLED: only pre-PICKED_UP; cancel pending offers & release rider capacity if assigned.
  // 3. Validate via `isValidTransition(order.status, nextStatus)`; reject illegal moves with 409.
  // 4. Update status + lifecycle timestamp (`accepted_at`/`ready_at`/`picked_up_at`/`delivered_at`/`cancelled_at`) + `updated_at = NOW()`.
  // 5. Append immutable audit entry to `order_events`.
  // 6. After COMMIT:
  //    - If nextStatus === 'READY', call `enqueueDispatch(order.id)` (M4 — never dispatch inline).
  //    - Publish tracking update via trackingService (M6).
  throw new AppError(501, 'NOT_IMPLEMENTED', 'POST /api/orders/:id/status is not implemented yet');
}
