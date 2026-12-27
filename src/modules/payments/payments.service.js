import { z } from 'zod';
import { withTransaction } from '../../config/db.js';
import { env } from '../../config/env.js';
import { AppError } from '../../middleware/errorHandler.js';
import {
  computeWebhookHmac,
  parseSignatureHeader,
  timingSafeHexEqual,
} from '../../utils/hash.js';
import { ORDER_STATUSES } from '../orders/orders.schemas.js';
import { publishOrderUpdate } from '../tracking/tracking.service.js';

export const MAX_WEBHOOK_AGE_SECONDS = 300;

const paymentWebhookEventSchema = z.object({
  id: z.string().min(1, 'Webhook event id is required'),
  type: z.string().min(1, 'Webhook event type is required'),
  data: z.object({
    order_id: z.string().uuid('data.order_id must be a valid UUID'),
    amount: z.number().finite().nonnegative().optional(),
  }),
});

/**
 * Verify raw-body HMAC-SHA256 payment webhook signature, deduplicate replays,
 * mark payment PAID/FAILED, and transition `PLACED -> ACCEPTED` on success.
 *
 * @param {{
 *   rawBody: Buffer | undefined,
 *   signatureHeader: string | undefined,
 *   event: unknown,
 * }} params
 * @returns {Promise<{ received: true, duplicate?: true, order_id?: string, status?: string }>}
 */
export async function processPaymentWebhook({ rawBody, signatureHeader, event }) {
  if (!rawBody || !Buffer.isBuffer(rawBody)) {
    throw new AppError(
      400,
      'MISSING_RAW_BODY',
      'Raw request body is required for webhook signature verification',
    );
  }

  const parsedSignature = parseSignatureHeader(signatureHeader);
  if (!parsedSignature) {
    throw new AppError(
      401,
      'INVALID_SIGNATURE',
      'Missing or malformed X-Signature header',
    );
  }

  const nowSeconds = Math.floor(Date.now() / 1000);
  const signatureTimestamp = Number(parsedSignature.timestamp);
  if (Math.abs(nowSeconds - signatureTimestamp) > MAX_WEBHOOK_AGE_SECONDS) {
    throw new AppError(
      401,
      'SIGNATURE_EXPIRED',
      'Webhook signature timestamp is outside the allowed 300-second window',
    );
  }

  const expectedHex = computeWebhookHmac(env.WEBHOOK_SECRET, parsedSignature.timestamp, rawBody);
  if (!timingSafeHexEqual(expectedHex, parsedSignature.v1)) {
    throw new AppError(401, 'INVALID_SIGNATURE', 'Webhook HMAC signature verification failed');
  }

  const parsedEvent = paymentWebhookEventSchema.safeParse(event);
  if (!parsedEvent.success) {
    const details = parsedEvent.error.issues.map((issue) => ({
      path: issue.path.join('.'),
      message: issue.message,
      code: issue.code,
    }));
    throw new AppError(400, 'VALIDATION_ERROR', 'Invalid webhook payload', details);
  }

  const { id: eventId, type: eventType, data } = parsedEvent.data;
  const { order_id: orderId, amount } = data;

  const txResult = await withTransaction(async (client) => {
    const { rows: dedupeRows } = await client.query(
      `INSERT INTO processed_webhooks (event_id, event_type)
       VALUES ($1, $2)
       ON CONFLICT (event_id) DO NOTHING
       RETURNING event_id`,
      [eventId, eventType],
    );

    if (dedupeRows.length === 0) {
      return { duplicate: true };
    }

    const { rows: orderRows } = await client.query(
      'SELECT * FROM orders WHERE id = $1 FOR UPDATE',
      [orderId],
    );
    if (orderRows.length === 0) {
      throw new AppError(404, 'ORDER_NOT_FOUND', 'Order not found');
    }

    const order = orderRows[0];
    let updatedOrder = order;

    if (eventType === 'payment.succeeded') {
      if (order.status === ORDER_STATUSES.CANCELLED) {
        const { rows } = await client.query(
          `UPDATE orders
           SET payment_status = 'PAID',
               updated_at = NOW()
           WHERE id = $1
           RETURNING *`,
          [orderId],
        );
        updatedOrder = rows[0];

        await client.query(
          `INSERT INTO order_events (order_id, from_status, to_status, actor_id, metadata)
           VALUES ($1, $2, $3, NULL, $4::jsonb)`,
          [
            orderId,
            order.status,
            order.status,
            JSON.stringify({
              webhook_event_id: eventId,
              amount: amount ?? null,
              note: 'payment_succeeded_on_cancelled_order',
            }),
          ],
        );
      } else if (order.status === ORDER_STATUSES.PLACED) {
        const { rows } = await client.query(
          `UPDATE orders
           SET payment_status = 'PAID',
               status = $2,
               accepted_at = COALESCE(accepted_at, NOW()),
               updated_at = NOW()
           WHERE id = $1
           RETURNING *`,
          [orderId, ORDER_STATUSES.ACCEPTED],
        );
        updatedOrder = rows[0];

        await client.query(
          `INSERT INTO order_events (order_id, from_status, to_status, actor_id, metadata)
           VALUES ($1, $2, $3, NULL, $4::jsonb)`,
          [
            orderId,
            ORDER_STATUSES.PLACED,
            ORDER_STATUSES.ACCEPTED,
            JSON.stringify({
              webhook_event_id: eventId,
              amount: amount ?? null,
            }),
          ],
        );
      } else {
        const { rows } = await client.query(
          `UPDATE orders
           SET payment_status = 'PAID',
               updated_at = NOW()
           WHERE id = $1
           RETURNING *`,
          [orderId],
        );
        updatedOrder = rows[0];

        await client.query(
          `INSERT INTO order_events (order_id, from_status, to_status, actor_id, metadata)
           VALUES ($1, $2, $3, NULL, $4::jsonb)`,
          [
            orderId,
            order.status,
            order.status,
            JSON.stringify({
              webhook_event_id: eventId,
              amount: amount ?? null,
            }),
          ],
        );
      }
    } else if (eventType === 'payment.failed') {
      if (order.payment_status !== 'PAID') {
        const { rows } = await client.query(
          `UPDATE orders
           SET payment_status = 'FAILED',
               updated_at = NOW()
           WHERE id = $1
           RETURNING *`,
          [orderId],
        );
        updatedOrder = rows[0];
      }

      await client.query(
        `INSERT INTO order_events (order_id, from_status, to_status, actor_id, metadata)
         VALUES ($1, $2, $3, NULL, $4::jsonb)`,
        [
          orderId,
          order.status,
          order.status,
          JSON.stringify({
            webhook_event_id: eventId,
            event_type: eventType,
            amount: amount ?? null,
          }),
        ],
      );
    }

    return {
      duplicate: false,
      order: updatedOrder,
      mutated: eventType === 'payment.succeeded' || eventType === 'payment.failed',
    };
  });

  if (txResult.duplicate) {
    return { received: true, duplicate: true };
  }

  if (txResult.mutated) {
    await publishOrderUpdate(txResult.order.id, {
      type: 'status',
      status: txResult.order.status,
      payment_status: txResult.order.payment_status,
      rider_id: txResult.order.rider_id ?? null,
      updated_at: txResult.order.updated_at,
    });
  }

  return {
    received: true,
    order_id: txResult.order.id,
    status: txResult.order.status,
  };
}
