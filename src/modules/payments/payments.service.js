import { AppError } from '../../middleware/errorHandler.js';

export const MAX_WEBHOOK_AGE_SECONDS = 300;

/**
 * Verify raw-body HMAC-SHA256 payment webhook signature, deduplicate replays,
 * mark payment PAID, and transition `PLACED -> ACCEPTED`.
 *
 * @param {{
 *   rawBody: Buffer | undefined,
 *   signatureHeader: string | undefined,
 *   event: { id?: string, type?: string, data?: { order_id?: string, amount?: number } },
 * }} _params
 * @returns {Promise<{ received: boolean, deduplicated?: boolean, order_id?: string, status?: string }>}
 */
export async function processPaymentWebhook(_params) {
  // TODO(M2): Implement full webhook verification & atomic processing:
  // 1. Parse `X-Signature` via `parseSignatureHeader(signatureHeader)`. Reject missing/malformed with 401.
  // 2. Enforce timestamp freshness window (|now - t| <= MAX_WEBHOOK_AGE_SECONDS). Reject stale with 401.
  // 3. Recompute HMAC via `computeWebhookHmac(env.WEBHOOK_SECRET, t, rawBody)` and compare with
  //    `timingSafeHexEqual(expected, v1)` (uses `crypto.timingSafeEqual`). Reject mismatch with 401.
  // 4. Validate payload `{ id, type, data: { order_id, amount } }` with Zod.
  // 5. Inside `withTransaction()`:
  //    - `INSERT INTO processed_webhooks (event_id, event_type) VALUES ($1, $2) ON CONFLICT DO NOTHING RETURNING event_id`
  //    - If 0 rows returned -> replay; commit and return `{ received: true, deduplicated: true }`.
  //    - Lock order `SELECT ... FROM orders WHERE id = $1 FOR UPDATE`.
  //    - On `payment.succeeded`: validate amount matches order.total, set `payment_status = 'PAID'`,
  //      transition `PLACED -> ACCEPTED`, set `accepted_at = NOW()`, `updated_at = NOW()`, write `order_events`.
  // 6. After COMMIT, publish tracking event to Redis Pub/Sub channel `order:track:{orderId}` (M6).
  throw new AppError(501, 'NOT_IMPLEMENTED', 'POST /api/payments/webhook is not implemented yet');
}
