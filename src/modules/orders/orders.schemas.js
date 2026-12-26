import { z } from 'zod';

export const ORDER_STATUSES = Object.freeze({
  PLACED: 'PLACED',
  ACCEPTED: 'ACCEPTED',
  READY: 'READY',
  PICKED_UP: 'PICKED_UP',
  DELIVERED: 'DELIVERED',
  CANCELLED: 'CANCELLED',
});

/**
 * Strict directed order lifecycle transition map.
 * - PLACED -> ACCEPTED requires payment_status === 'PAID' (normally via webhook M6).
 * - ACCEPTED -> READY triggers BullMQ async dispatch enqueue (M4).
 * - DELIVERED and CANCELLED are terminal states.
 */
export const ALLOWED_ORDER_TRANSITIONS = Object.freeze({
  [ORDER_STATUSES.PLACED]: Object.freeze([ORDER_STATUSES.ACCEPTED, ORDER_STATUSES.CANCELLED]),
  [ORDER_STATUSES.ACCEPTED]: Object.freeze([ORDER_STATUSES.READY, ORDER_STATUSES.CANCELLED]),
  [ORDER_STATUSES.READY]: Object.freeze([ORDER_STATUSES.PICKED_UP, ORDER_STATUSES.CANCELLED]),
  [ORDER_STATUSES.PICKED_UP]: Object.freeze([ORDER_STATUSES.DELIVERED]),
  [ORDER_STATUSES.DELIVERED]: Object.freeze([]),
  [ORDER_STATUSES.CANCELLED]: Object.freeze([]),
});

export function isValidTransition(fromStatus, toStatus) {
  const allowed = ALLOWED_ORDER_TRANSITIONS[fromStatus];
  return Array.isArray(allowed) && allowed.includes(toStatus);
}

export const orderIdParamSchema = z.object({
  id: z.string().uuid('Order id must be a valid UUID'),
});

export const idempotencyHeaderSchema = z.object({
  'idempotency-key': z.string().trim().min(1, 'Idempotency-Key header is required').max(255),
});

const coordsSchema = z.object({
  lat: z.number().finite().min(-90).max(90),
  lng: z.number().finite().min(-180).max(180),
});

export const orderItemSchema = z
  .object({
    name: z.string().min(1).optional(),
    item_id: z.string().min(1).optional(),
    price: z.number().finite().min(0).optional(),
    unit_price: z.number().finite().min(0).optional(),
    quantity: z.number().int().min(1).optional(),
  })
  .passthrough();

export const createOrderBodySchema = z
  .object({
    restaurant_id: z.string().uuid('restaurant_id must be a valid UUID'),
    items: z.array(orderItemSchema).default([]),
    total: z.number().finite().min(0, 'total must be non-negative').optional(),
    delivery_lat: z.number().finite().min(-90).max(90).optional(),
    delivery_lng: z.number().finite().min(-180).max(180).optional(),
    delivery_location: coordsSchema.optional(),
    dropoff: coordsSchema.optional(),
  })
  .superRefine((data, ctx) => {
    const hasLat = data.delivery_lat !== undefined;
    const hasLng = data.delivery_lng !== undefined;
    if (hasLat !== hasLng) {
      ctx.addIssue({
        code: 'custom',
        path: [hasLat ? 'delivery_lng' : 'delivery_lat'],
        message: 'Both delivery_lat and delivery_lng must be provided together',
      });
    }
  });

export const updateOrderStatusBodySchema = z.object({
  status: z.enum([
    ORDER_STATUSES.ACCEPTED,
    ORDER_STATUSES.READY,
    ORDER_STATUSES.PICKED_UP,
    ORDER_STATUSES.DELIVERED,
    ORDER_STATUSES.CANCELLED,
  ]),
  reason: z.string().trim().max(500).optional(),
});
