import { query } from '../../config/db.js';
import { ROLES } from '../../middleware/auth.js';
import { AppError } from '../../middleware/errorHandler.js';
import { computeOrderEta } from '../../utils/geo.js';
import { getRiderLocationFromRedis } from '../tracking/tracking.service.js';

const UUID_REGEX = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

/**
 * Exact operations delay classification enum codes.
 */
export const DELAY_REASONS = Object.freeze({
  ON_TIME: 'ON_TIME',
  PAYMENT_PENDING: 'PAYMENT_PENDING',
  RESTAURANT_PREP_DELAY: 'RESTAURANT_PREP_DELAY',
  DISPATCH_NO_RIDER_AVAILABLE: 'DISPATCH_NO_RIDER_AVAILABLE',
  RIDER_OFFLINE_OR_STALLED: 'RIDER_OFFLINE_OR_STALLED',
  RIDER_PICKUP_DELAY: 'RIDER_PICKUP_DELAY',
  TRANSIT_DELAY: 'TRANSIT_DELAY',
  ORDER_CANCELLED: 'ORDER_CANCELLED',
  DELIVERED: 'DELIVERED',
});

/**
 * OpenAI-compatible read-only function tool definitions exposed to the support LLM.
 */
export const SUPPORT_TOOL_DEFINITIONS = Object.freeze([
  {
    type: 'function',
    function: {
      name: 'get_order_details',
      description:
        'Fetch authoritative order status, payment status, total, rider_id, and lifecycle timestamps from PostgreSQL.',
      parameters: {
        type: 'object',
        properties: {
          order_id: { type: 'string', description: 'UUID of the order to inspect' },
        },
        required: ['order_id'],
      },
    },
  },
  {
    type: 'function',
    function: {
      name: 'get_order_timeline',
      description:
        'Fetch chronological order_events and a dispatch_offers status count summary from PostgreSQL.',
      parameters: {
        type: 'object',
        properties: {
          order_id: { type: 'string', description: 'UUID of the order to inspect' },
        },
        required: ['order_id'],
      },
    },
  },
  {
    type: 'function',
    function: {
      name: 'get_live_rider_eta',
      description:
        'Check assigned rider presence and coordinates in Redis and compute dynamic Haversine ETA and distance.',
      parameters: {
        type: 'object',
        properties: {
          order_id: { type: 'string', description: 'UUID of the order to inspect' },
        },
        required: ['order_id'],
      },
    },
  },
  {
    type: 'function',
    function: {
      name: 'classify_order_delay',
      description:
        'Run the deterministic ops delay classifier using PostgreSQL timestamps, dispatch offers, and rider heartbeat.',
      parameters: {
        type: 'object',
        properties: {
          order_id: { type: 'string', description: 'UUID of the order to inspect' },
        },
        required: ['order_id'],
      },
    },
  },
]);

/**
 * Fetch an order joined with restaurant coordinates and enforce strict requester ownership.
 * Requester identity MUST come directly from Express auth, never from LLM tool arguments.
 *
 * @param {string} orderId
 * @param {{ requesterId: string, requesterRole: string }} requester
 */
export async function assertAuthorizedOrder(orderId, requester) {
  if (!orderId || !UUID_REGEX.test(orderId)) {
    throw new AppError(400, 'VALIDATION_ERROR', 'order_id must be a valid UUID');
  }

  const { rows } = await query(
    `SELECT o.*, r.lat AS restaurant_lat, r.lng AS restaurant_lng
     FROM orders o
     JOIN restaurants r ON r.id = o.restaurant_id
     WHERE o.id = $1`,
    [orderId],
  );

  if (rows.length === 0) {
    throw new AppError(404, 'ORDER_NOT_FOUND', 'Order not found');
  }

  const order = rows[0];
  if (requester.requesterRole !== ROLES.ADMIN && order.customer_id !== requester.requesterId) {
    throw new AppError(403, 'FORBIDDEN', 'You do not have permission to access this order');
  }

  return order;
}

/**
 * Compute elapsed minutes since a timestamp relative to `nowMs`.
 * @param {string | Date | null | undefined} timestamp
 * @param {number} nowMs
 * @returns {number}
 */
function minutesSince(timestamp, nowMs) {
  if (!timestamp) return 0;
  const tsMs = new Date(timestamp).getTime();
  if (!Number.isFinite(tsMs)) return 0;
  return Number(Math.max(0, (nowMs - tsMs) / 60_000).toFixed(1));
}

/**
 * Tool 1: Authoritative order details from PostgreSQL.
 * @param {{ order_id: string }} args
 * @param {{ requesterId: string, requesterRole: string }} requester
 */
export async function getOrderDetails(args, requester) {
  const order = await assertAuthorizedOrder(args.order_id, requester);
  return {
    id: order.id,
    status: order.status,
    payment_status: order.payment_status,
    total: Number(order.total),
    rider_id: order.rider_id ?? null,
    created_at: order.created_at,
    accepted_at: order.accepted_at ?? null,
    ready_at: order.ready_at ?? null,
    picked_up_at: order.picked_up_at ?? null,
    delivered_at: order.delivered_at ?? null,
    cancelled_at: order.cancelled_at ?? null,
    current_time: new Date().toISOString(),
  };
}

/**
 * Tool 2: Order timeline (`order_events`) + `dispatch_offers` count summary.
 * @param {{ order_id: string }} args
 * @param {{ requesterId: string, requesterRole: string }} requester
 */
export async function getOrderTimeline(args, requester) {
  const order = await assertAuthorizedOrder(args.order_id, requester);

  const [eventsResult, offersResult] = await Promise.all([
    query(
      `SELECT id, from_status, to_status, actor_id, metadata, created_at
       FROM order_events
       WHERE order_id = $1
       ORDER BY created_at ASC`,
      [order.id],
    ),
    query(
      `SELECT status, COUNT(*)::int AS count
       FROM dispatch_offers
       WHERE order_id = $1
       GROUP BY status`,
      [order.id],
    ),
  ]);

  const offerSummary = {
    PENDING: 0,
    EXPIRED: 0,
    ACCEPTED: 0,
    DECLINED: 0,
    CANCELLED: 0,
  };
  for (const row of offersResult.rows) {
    if (row.status in offerSummary) {
      offerSummary[row.status] = Number(row.count);
    }
  }

  return {
    order_id: order.id,
    events: eventsResult.rows,
    offer_summary: offerSummary,
  };
}

/**
 * Tool 3: Live rider position from Redis + dynamic Haversine ETA.
 * @param {{ order_id: string }} args
 * @param {{ requesterId: string, requesterRole: string }} requester
 */
export async function getLiveRiderEta(args, requester) {
  const order = await assertAuthorizedOrder(args.order_id, requester);
  const liveRider = order.rider_id
    ? await getRiderLocationFromRedis(order.rider_id)
    : { location: null, online: false };

  const eta = computeOrderEta({
    order,
    restaurant: {
      lat: Number(order.restaurant_lat),
      lng: Number(order.restaurant_lng),
    },
    riderLocation: liveRider.location,
  });

  return {
    order_id: order.id,
    rider_assigned: Boolean(order.rider_id),
    rider_online: liveRider.online,
    rider_location: liveRider.location,
    eta_seconds: eta.eta_seconds,
    distance_km: eta.distance_km,
  };
}

/**
 * Tool 4: Purely deterministic ops delay classifier backed by real DB/Redis state.
 * @param {{ order_id: string }} args
 * @param {{ requesterId: string, requesterRole: string }} requester
 */
export async function classifyOrderDelay(args, requester) {
  const order = await assertAuthorizedOrder(args.order_id, requester);
  const nowMs = Date.now();

  if (order.status === 'CANCELLED') {
    return {
      is_delayed: false,
      delay_reason: DELAY_REASONS.ORDER_CANCELLED,
      minutes_in_current_stage: 0,
      summary: 'This order has been cancelled.',
    };
  }

  if (order.status === 'DELIVERED') {
    return {
      is_delayed: false,
      delay_reason: DELAY_REASONS.DELIVERED,
      minutes_in_current_stage: 0,
      summary: 'This order has been delivered.',
    };
  }

  const [offersResult, eventsResult, liveRider] = await Promise.all([
    query(
      `SELECT status, COUNT(*)::int AS count
       FROM dispatch_offers
       WHERE order_id = $1
       GROUP BY status`,
      [order.id],
    ),
    query(
      `SELECT metadata, created_at
       FROM order_events
       WHERE order_id = $1
       ORDER BY created_at ASC`,
      [order.id],
    ),
    order.rider_id
      ? getRiderLocationFromRedis(order.rider_id)
      : Promise.resolve({ location: null, online: false }),
  ]);

  let expiredOffers = 0;
  for (const row of offersResult.rows) {
    if (row.status === 'EXPIRED') {
      expiredOffers = Number(row.count);
    }
  }

  let latestAssignedAt = null;
  for (const ev of eventsResult.rows) {
    if (ev?.metadata?.event === 'RIDER_ASSIGNED') {
      latestAssignedAt = ev.created_at;
    }
  }

  if (order.status === 'PLACED') {
    const mins = minutesSince(order.created_at, nowMs);
    if (mins > 5) {
      return {
        is_delayed: true,
        delay_reason: DELAY_REASONS.PAYMENT_PENDING,
        minutes_in_current_stage: mins,
        summary: `Order has been awaiting payment confirmation for ${mins} minutes.`,
      };
    }
    return {
      is_delayed: false,
      delay_reason: DELAY_REASONS.ON_TIME,
      minutes_in_current_stage: mins,
      summary: `Order is placed and awaiting payment (${mins} minutes elapsed).`,
    };
  }

  if (order.status === 'ACCEPTED') {
    const mins = minutesSince(order.accepted_at ?? order.updated_at ?? order.created_at, nowMs);
    if (mins > 15) {
      return {
        is_delayed: true,
        delay_reason: DELAY_REASONS.RESTAURANT_PREP_DELAY,
        minutes_in_current_stage: mins,
        summary: `Restaurant preparation has taken ${mins} minutes (over the 15-minute target).`,
      };
    }
    return {
      is_delayed: false,
      delay_reason: DELAY_REASONS.ON_TIME,
      minutes_in_current_stage: mins,
      summary: `Restaurant is preparing the order (${mins} minutes elapsed).`,
    };
  }

  if (order.status === 'READY' && !order.rider_id) {
    const mins = minutesSince(order.ready_at ?? order.updated_at ?? order.created_at, nowMs);
    if (mins > 3 || expiredOffers >= 2) {
      return {
        is_delayed: true,
        delay_reason: DELAY_REASONS.DISPATCH_NO_RIDER_AVAILABLE,
        minutes_in_current_stage: mins,
        summary: `Order has been READY and waiting for a rider for ${mins} minutes (${expiredOffers} expired offers).`,
      };
    }
    return {
      is_delayed: false,
      delay_reason: DELAY_REASONS.ON_TIME,
      minutes_in_current_stage: mins,
      summary: `Order is READY and dispatch is assigning a nearby rider (${mins} minutes elapsed).`,
    };
  }

  // Active order with an assigned rider: check heartbeat presence first.
  if (order.rider_id && !liveRider.online) {
    const stageRef =
      order.status === 'PICKED_UP'
        ? order.picked_up_at ?? order.updated_at
        : latestAssignedAt ?? order.ready_at ?? order.updated_at;
    const mins = minutesSince(stageRef, nowMs);
    return {
      is_delayed: true,
      delay_reason: DELAY_REASONS.RIDER_OFFLINE_OR_STALLED,
      minutes_in_current_stage: mins,
      summary: `Assigned rider appears offline (heartbeat missing) during ${order.status} stage.`,
    };
  }

  if (order.status === 'READY' && order.rider_id) {
    const mins = minutesSince(latestAssignedAt ?? order.ready_at ?? order.updated_at, nowMs);
    if (mins > 10) {
      return {
        is_delayed: true,
        delay_reason: DELAY_REASONS.RIDER_PICKUP_DELAY,
        minutes_in_current_stage: mins,
        summary: `Assigned rider has not picked up the order after ${mins} minutes.`,
      };
    }
    return {
      is_delayed: false,
      delay_reason: DELAY_REASONS.ON_TIME,
      minutes_in_current_stage: mins,
      summary: `Order is READY and assigned rider is heading to the restaurant (${mins} minutes elapsed).`,
    };
  }

  // PICKED_UP with online rider
  const mins = minutesSince(order.picked_up_at ?? order.updated_at, nowMs);
  if (mins > 25) {
    return {
      is_delayed: true,
      delay_reason: DELAY_REASONS.TRANSIT_DELAY,
      minutes_in_current_stage: mins,
      summary: `Order has been in transit for ${mins} minutes (over the 25-minute target).`,
    };
  }
  return {
    is_delayed: false,
    delay_reason: DELAY_REASONS.ON_TIME,
    minutes_in_current_stage: mins,
    summary: `Rider is en route with the order (${mins} minutes in transit).`,
  };
}

/**
 * Read-only tool dispatcher called by the support LLM tool-calling loop.
 *
 * @param {string} toolName
 * @param {Record<string, any>} args
 * @param {{ requesterId: string, requesterRole: string }} requester
 */
export async function executeSupportTool(toolName, args, requester) {
  switch (toolName) {
    case 'get_order_details':
      return getOrderDetails(args, requester);

    case 'get_order_timeline':
      return getOrderTimeline(args, requester);

    case 'get_live_rider_eta':
      return getLiveRiderEta(args, requester);

    case 'classify_order_delay':
      return classifyOrderDelay(args, requester);

    default:
      throw new AppError(400, 'UNKNOWN_SUPPORT_TOOL', `Unsupported support tool: ${toolName}`);
  }
}
