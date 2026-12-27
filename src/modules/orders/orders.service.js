import { query, withTransaction } from '../../config/db.js';
import { REDIS_KEYS, redis } from '../../config/redis.js';
import { ROLES } from '../../middleware/auth.js';
import { AppError } from '../../middleware/errorHandler.js';
import { logger } from '../../utils/logger.js';
import { hashRequestBody } from '../../utils/hash.js';
import { enqueueDispatch } from '../dispatch/dispatch.queue.js';
import { publishOrderUpdate } from '../tracking/tracking.service.js';
import { ORDER_STATUSES, isValidTransition } from './orders.schemas.js';

const DEFAULT_DROPOFF_OFFSET_DEG = 0.005;

/**
 * Round monetary values to 2 decimal places matching PostgreSQL NUMERIC(10, 2).
 * @param {number} value
 * @returns {number}
 */
function roundMoney(value) {
  return Math.round((value + Number.EPSILON) * 100) / 100;
}

/**
 * Clamp a coordinate value inside valid geographic bounds.
 * @param {number} value
 * @param {number} min
 * @param {number} max
 */
function clampCoord(value, min, max) {
  return Number(Math.min(max, Math.max(min, value)).toFixed(6));
}

/**
 * Serialize a PostgreSQL `orders` row for API responses.
 * Always casts `NUMERIC(10, 2)` (`total`) from string to a real JS number.
 *
 * @param {Record<string, any>} row
 */
export function serializeOrder(row) {
  return {
    id: row.id,
    customer_id: row.customer_id,
    restaurant_id: row.restaurant_id,
    rider_id: row.rider_id ?? null,
    status: row.status,
    payment_status: row.payment_status,
    total: Number(row.total),
    items: Array.isArray(row.items) ? row.items : [],
    delivery_lat: Number(row.delivery_lat),
    delivery_lng: Number(row.delivery_lng),
    created_at: row.created_at,
    updated_at: row.updated_at,
    accepted_at: row.accepted_at ?? null,
    ready_at: row.ready_at ?? null,
    picked_up_at: row.picked_up_at ?? null,
    delivered_at: row.delivered_at ?? null,
    cancelled_at: row.cancelled_at ?? null,
  };
}

/**
 * Compute normalized order payload (total + delivery coords fallback) for canonical hashing.
 * @param {Record<string, any>} payload
 * @param {{ lat: number, lng: number }} restaurant
 */
function normalizeOrderPayload(payload, restaurant) {
  const items = Array.isArray(payload.items) ? payload.items : [];

  const computedTotal =
    payload.total !== undefined
      ? roundMoney(payload.total)
      : roundMoney(
          items.reduce((sum, item) => {
            const unitPrice = item.price ?? item.unit_price ?? 0;
            const qty = item.quantity ?? 1;
            return sum + unitPrice * qty;
          }, 0),
        );

  let deliveryLat;
  let deliveryLng;

  if (payload.delivery_lat !== undefined && payload.delivery_lng !== undefined) {
    deliveryLat = payload.delivery_lat;
    deliveryLng = payload.delivery_lng;
  } else if (payload.delivery_location) {
    deliveryLat = payload.delivery_location.lat;
    deliveryLng = payload.delivery_location.lng;
  } else if (payload.dropoff) {
    deliveryLat = payload.dropoff.lat;
    deliveryLng = payload.dropoff.lng;
  } else {
    deliveryLat = clampCoord(Number(restaurant.lat) + DEFAULT_DROPOFF_OFFSET_DEG, -90, 90);
    deliveryLng = clampCoord(Number(restaurant.lng) + DEFAULT_DROPOFF_OFFSET_DEG, -180, 180);
  }

  return {
    restaurant_id: payload.restaurant_id,
    items,
    total: computedTotal,
    delivery_lat: deliveryLat,
    delivery_lng: deliveryLng,
  };
}

/**
 * Resolve an existing `idempotency_keys` record into a replay response or 409 conflict.
 * @param {{ request_hash: string, response_body: Record<string, any> }} existing
 * @param {string} requestHash
 */
function resolveIdempotencyHit(existing, requestHash) {
  if (existing.request_hash === requestHash) {
    return {
      statusCode: 200,
      body: existing.response_body,
    };
  }
  throw new AppError(
    409,
    'IDEMPOTENCY_CONFLICT',
    'Idempotency-Key was already used with a different request payload',
  );
}

/**
 * @typedef {Object} ActorContext
 * @property {string} id
 * @property {'customer'|'restaurant'|'rider'|'admin'} role
 */

/**
 * Create an order idempotently using `(Idempotency-Key, customerId)` and canonical SHA-256 hash.
 * Race-safe: concurrent duplicates that collide on `idempotency_keys` PK (23505) roll back their
 * speculative order insert and replay the winning row (200) or return 409 on payload mismatch.
 *
 * @param {{ customerId: string, idempotencyKey: string, payload: Record<string, any> }} params
 * @returns {Promise<{ statusCode: number, body: Record<string, any> }>}
 */
export async function createOrder({ customerId, idempotencyKey, payload }) {
  const restaurantResult = await query(
    'SELECT id, lat, lng FROM restaurants WHERE id = $1',
    [payload.restaurant_id],
  );
  if (restaurantResult.rows.length === 0) {
    throw new AppError(404, 'RESTAURANT_NOT_FOUND', 'Restaurant not found');
  }

  const normalized = normalizeOrderPayload(payload, restaurantResult.rows[0]);
  const requestHash = hashRequestBody(normalized);

  // Fast path for sequential retries before opening a write transaction.
  const existingResult = await query(
    'SELECT request_hash, response_body FROM idempotency_keys WHERE key = $1 AND user_id = $2',
    [idempotencyKey, customerId],
  );
  if (existingResult.rows.length > 0) {
    return resolveIdempotencyHit(existingResult.rows[0], requestHash);
  }

  try {
    return await withTransaction(async (client) => {
      const { rows: orderRows } = await client.query(
        `INSERT INTO orders (
           customer_id,
           restaurant_id,
           status,
           payment_status,
           total,
           items,
           delivery_lat,
           delivery_lng
         )
         VALUES ($1, $2, $3, $4, $5, $6::jsonb, $7, $8)
         RETURNING *`,
        [
          customerId,
          normalized.restaurant_id,
          ORDER_STATUSES.PLACED,
          'PENDING',
          normalized.total,
          JSON.stringify(normalized.items),
          normalized.delivery_lat,
          normalized.delivery_lng,
        ],
      );

      const serialized = serializeOrder(orderRows[0]);

      await client.query(
        `INSERT INTO order_events (order_id, from_status, to_status, actor_id, metadata)
         VALUES ($1, NULL, $2, $3, $4::jsonb)`,
        [serialized.id, ORDER_STATUSES.PLACED, customerId, JSON.stringify({})],
      );

      await client.query(
        `INSERT INTO idempotency_keys (key, user_id, request_hash, status_code, response_body)
         VALUES ($1, $2, $3, $4, $5::jsonb)`,
        [idempotencyKey, customerId, requestHash, 201, JSON.stringify(serialized)],
      );

      return {
        statusCode: 201,
        body: serialized,
      };
    });
  } catch (err) {
    if (err?.code === '23505') {
      const winnerResult = await query(
        'SELECT request_hash, response_body FROM idempotency_keys WHERE key = $1 AND user_id = $2',
        [idempotencyKey, customerId],
      );
      if (winnerResult.rows.length > 0) {
        return resolveIdempotencyHit(winnerResult.rows[0], requestHash);
      }
    }
    throw err;
  }
}

/**
 * Fetch an order with strict role/ownership/assignment access checks.
 *
 * @param {{ orderId: string, actor: ActorContext }} params
 * @returns {Promise<Record<string, any>>}
 */
export async function getOrderById({ orderId, actor }) {
  const { rows } = await query('SELECT * FROM orders WHERE id = $1', [orderId]);
  if (rows.length === 0) {
    throw new AppError(404, 'ORDER_NOT_FOUND', 'Order not found');
  }

  const order = rows[0];
  let allowed = false;

  if (actor.role === ROLES.ADMIN) {
    allowed = true;
  } else if (actor.role === ROLES.CUSTOMER && order.customer_id === actor.id) {
    allowed = true;
  } else if (actor.role === ROLES.RESTAURANT && order.restaurant_id === actor.id) {
    allowed = true;
  } else if (actor.role === ROLES.RIDER) {
    if (order.rider_id === actor.id) {
      allowed = true;
    } else {
      const offerResult = await query(
        `SELECT 1 FROM dispatch_offers
         WHERE order_id = $1 AND rider_id = $2 AND status = 'PENDING'
         LIMIT 1`,
        [orderId, actor.id],
      );
      allowed = offerResult.rows.length > 0;
    }
  }

  if (!allowed) {
    throw new AppError(403, 'FORBIDDEN', 'You do not have permission to view this order');
  }

  return serializeOrder(order);
}

/**
 * Validate whether `actor` may perform the target transition on `order`.
 * @param {Record<string, any>} order
 * @param {string} nextStatus
 * @param {ActorContext} actor
 */
function assertTransitionAuthorized(order, nextStatus, actor) {
  if (actor.role === ROLES.ADMIN) {
    return;
  }

  switch (nextStatus) {
    case ORDER_STATUSES.ACCEPTED:
    case ORDER_STATUSES.READY:
      if (actor.role === ROLES.RESTAURANT && order.restaurant_id === actor.id) {
        return;
      }
      break;

    case ORDER_STATUSES.PICKED_UP:
      if (actor.role === ROLES.RIDER) {
        if (!order.rider_id) {
          throw new AppError(
            409,
            'RIDER_NOT_ASSIGNED',
            'Order cannot be picked up before a rider is assigned',
          );
        }
        if (order.rider_id === actor.id) {
          return;
        }
      }
      break;

    case ORDER_STATUSES.DELIVERED:
      if (actor.role === ROLES.RIDER && order.rider_id === actor.id) {
        return;
      }
      break;

    case ORDER_STATUSES.CANCELLED:
      if (
        (actor.role === ROLES.CUSTOMER && order.customer_id === actor.id) ||
        (actor.role === ROLES.RESTAURANT && order.restaurant_id === actor.id)
      ) {
        return;
      }
      break;

    default:
      break;
  }

  throw new AppError(
    403,
    'FORBIDDEN',
    `Role '${actor.role}' is not authorized to transition this order to '${nextStatus}'`,
  );
}

const TIMESTAMP_COLUMN_BY_STATUS = Object.freeze({
  [ORDER_STATUSES.ACCEPTED]: 'accepted_at',
  [ORDER_STATUSES.READY]: 'ready_at',
  [ORDER_STATUSES.PICKED_UP]: 'picked_up_at',
  [ORDER_STATUSES.DELIVERED]: 'delivered_at',
  [ORDER_STATUSES.CANCELLED]: 'cancelled_at',
});

/**
 * Lock an assigned rider row and decrement `active_order_count` safely (>= 0).
 * Always called AFTER locking the `orders` row to maintain consistent lock order.
 * @param {import('pg').PoolClient} client
 * @param {string} riderId
 */
async function decrementRiderActiveOrderCount(client, riderId) {
  await client.query('SELECT id FROM users WHERE id = $1 FOR UPDATE', [riderId]);
  await client.query(
    `UPDATE users
     SET active_order_count = GREATEST(active_order_count - 1, 0)
     WHERE id = $1`,
    [riderId],
  );
}

/**
 * Transition an order along the strict state machine inside an ACID transaction.
 * Dispatches BullMQ job and publishes Redis tracking events strictly AFTER commit.
 *
 * @param {{ orderId: string, nextStatus: string, reason?: string, actor: ActorContext }} params
 * @returns {Promise<Record<string, any>>}
 */
export async function updateOrderStatus({ orderId, nextStatus, reason, actor }) {
  const { order: updatedOrder, previousRiderId } = await withTransaction(async (client) => {
    const { rows } = await client.query('SELECT * FROM orders WHERE id = $1 FOR UPDATE', [orderId]);
    if (rows.length === 0) {
      throw new AppError(404, 'ORDER_NOT_FOUND', 'Order not found');
    }

    const order = rows[0];

    if (!isValidTransition(order.status, nextStatus)) {
      throw new AppError(
        409,
        'INVALID_STATE_TRANSITION',
        `Cannot transition order from '${order.status}' to '${nextStatus}'`,
        { from: order.status, to: nextStatus },
      );
    }

    assertTransitionAuthorized(order, nextStatus, actor);

    if (nextStatus === ORDER_STATUSES.ACCEPTED && order.payment_status !== 'PAID') {
      throw new AppError(
        409,
        'PAYMENT_REQUIRED',
        'Order cannot be accepted before payment is confirmed',
        { payment_status: order.payment_status },
      );
    }

    if (nextStatus === ORDER_STATUSES.PICKED_UP && !order.rider_id) {
      throw new AppError(
        409,
        'RIDER_NOT_ASSIGNED',
        'Order cannot be picked up before a rider is assigned',
      );
    }

    if (nextStatus === ORDER_STATUSES.CANCELLED) {
      await client.query(
        `UPDATE dispatch_offers
         SET status = 'CANCELLED'
         WHERE order_id = $1 AND status = 'PENDING'`,
        [orderId],
      );
    }

    if (
      (nextStatus === ORDER_STATUSES.DELIVERED || nextStatus === ORDER_STATUSES.CANCELLED) &&
      order.rider_id
    ) {
      await decrementRiderActiveOrderCount(client, order.rider_id);
    }

    const timestampColumn = TIMESTAMP_COLUMN_BY_STATUS[nextStatus];
    const { rows: updatedRows } = await client.query(
      `UPDATE orders
       SET status = $2,
           ${timestampColumn} = NOW(),
           updated_at = NOW()
       WHERE id = $1
       RETURNING *`,
      [orderId, nextStatus],
    );

    const metadata = reason ? { reason } : {};
    await client.query(
      `INSERT INTO order_events (order_id, from_status, to_status, actor_id, metadata)
       VALUES ($1, $2, $3, $4, $5::jsonb)`,
      [orderId, order.status, nextStatus, actor.id, JSON.stringify(metadata)],
    );

    return {
      order: serializeOrder(updatedRows[0]),
      previousRiderId: order.rider_id ?? null,
    };
  });

  // Post-commit side effects: never executed inside the DB transaction lock.
  if (nextStatus === ORDER_STATUSES.READY) {
    try {
      await enqueueDispatch(updatedOrder.id);
    } catch (err) {
      logger.error('orders', 'Failed to enqueue dispatch job', {
        order_id: updatedOrder.id,
        error: err.message,
      });
    }
  }

  if (
    (nextStatus === ORDER_STATUSES.DELIVERED || nextStatus === ORDER_STATUSES.CANCELLED) &&
    previousRiderId
  ) {
    try {
      await redis.srem(REDIS_KEYS.riderActiveOrders(previousRiderId), updatedOrder.id);
    } catch (err) {
      logger.error('orders', 'Failed to remove order from rider active set', {
        order_id: updatedOrder.id,
        rider_id: previousRiderId,
        error: err.message,
      });
    }
  }

  await publishOrderUpdate(updatedOrder.id, {
    type: 'status',
    status: updatedOrder.status,
    payment_status: updatedOrder.payment_status,
    rider_id: updatedOrder.rider_id,
    updated_at: updatedOrder.updated_at,
  });

  return updatedOrder;
}
