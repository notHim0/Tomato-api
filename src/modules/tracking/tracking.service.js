import { query } from '../../config/db.js';
import { REDIS_KEYS, redis, redisSub } from '../../config/redis.js';
import { ROLES } from '../../middleware/auth.js';
import { AppError } from '../../middleware/errorHandler.js';
import { logger } from '../../utils/logger.js';
import { computeOrderEta } from '../../utils/geo.js';

const CHANNEL_PREFIX = 'order:track:';
const ORDER_CONTEXT_CACHE_TTL_MS = 30_000;
const SSE_KEEPALIVE_INTERVAL_MS = 15_000;
const TERMINAL_STATUSES = new Set(['DELIVERED', 'CANCELLED']);

/**
 * In-memory registry mapping orderId -> Set of active SSE response streams.
 * @type {Map<string, Set<import('express').Response>>}
 */
const activeStreams = new Map();

/**
 * Short-lived cache of `{ order, restaurant, cachedAt }` per tracked orderId
 * to avoid hitting PostgreSQL on every 5-second rider GPS ping.
 * Invalidated on status/assignment events and when the last subscriber disconnects.
 * @type {Map<string, { order: Record<string, any>, restaurant: { lat: number, lng: number }, cachedAt: number }>}
 */
const orderContextCache = new Map();

/**
 * Keep-alive interval timers keyed by SSE response stream for clean teardown.
 * @type {Map<import('express').Response, NodeJS.Timeout>}
 */
const streamTimers = new Map();

let subscriberInitialized = false;

/**
 * Read a rider's current location from Redis heartbeat first, falling back to `GEOPOS riders:geo`.
 *
 * @param {string | null | undefined} riderId
 * @returns {Promise<{ location: { lat: number, lng: number } | null, online: boolean }>}
 */
export async function getRiderLocationFromRedis(riderId) {
  if (!riderId) {
    return { location: null, online: false };
  }

  try {
    const hbRaw = await redis.get(REDIS_KEYS.riderHeartbeat(riderId));
    if (hbRaw) {
      const parsed = JSON.parse(hbRaw);
      const lat = Number(parsed?.lat);
      const lng = Number(parsed?.lng);
      if (Number.isFinite(lat) && Number.isFinite(lng)) {
        return { location: { lat, lng }, online: true };
      }
    }
  } catch (err) {
    logger.error('tracking', 'Failed to read rider heartbeat', {
      rider_id: riderId,
      error: err.message,
    });
  }

  try {
    const geoposResult = await redis.geopos(REDIS_KEYS.RIDERS_GEO, riderId);
    const pair = geoposResult?.[0];
    if (Array.isArray(pair) && pair.length >= 2) {
      // Redis GEOPOS returns [longitude, latitude].
      const lng = Number(pair[0]);
      const lat = Number(pair[1]);
      if (Number.isFinite(lat) && Number.isFinite(lng)) {
        return { location: { lat, lng }, online: false };
      }
    }
  } catch (err) {
    logger.error('tracking', 'Failed to read rider GEOPOS', {
      rider_id: riderId,
      error: err.message,
    });
  }

  return { location: null, online: false };
}

/**
 * Load an order joined with its restaurant coordinates (cached briefly for active SSE orders).
 * @param {string} orderId
 */
async function getOrderContext(orderId, { forceRefresh = false } = {}) {
  const cached = orderContextCache.get(orderId);
  if (!forceRefresh && cached && Date.now() - cached.cachedAt < ORDER_CONTEXT_CACHE_TTL_MS) {
    return cached;
  }

  const { rows } = await query(
    `SELECT o.*, r.lat AS restaurant_lat, r.lng AS restaurant_lng
     FROM orders o
     JOIN restaurants r ON r.id = o.restaurant_id
     WHERE o.id = $1`,
    [orderId],
  );

  if (rows.length === 0) {
    orderContextCache.delete(orderId);
    return null;
  }

  const row = rows[0];
  const context = {
    order: row,
    restaurant: {
      lat: Number(row.restaurant_lat),
      lng: Number(row.restaurant_lng),
    },
    cachedAt: Date.now(),
  };
  orderContextCache.set(orderId, context);
  return context;
}

/**
 * Safely write a standard SSE `data:` frame to a single response stream.
 * @param {import('express').Response} res
 * @param {Record<string, any>} payload
 */
function writeSseData(res, payload) {
  if (res.writableEnded || res.destroyed) {
    return false;
  }
  res.write(`data: ${JSON.stringify(payload)}\n\n`);
  return true;
}

/**
 * Clear and delete the keep-alive timer associated with an SSE response.
 * @param {import('express').Response} res
 */
function clearStreamTimer(res) {
  const timer = streamTimers.get(res);
  if (timer) {
    clearInterval(timer);
    streamTimers.delete(res);
  }
}

/**
 * Publish a tracking/status/location event to Redis Pub/Sub channel `order:track:{orderId}`.
 * Errors are logged and swallowed so callers never fail a committed HTTP response.
 *
 * @param {string} orderId
 * @param {Record<string, any>} payload
 * @returns {Promise<boolean>}
 */
export async function publishOrderEvent(orderId, payload) {
  try {
    const channel = REDIS_KEYS.orderTrackChannel(orderId);
    const message = JSON.stringify({
      order_id: orderId,
      ...payload,
      updated_at: payload?.updated_at ?? new Date().toISOString(),
    });
    await redis.publish(channel, message);
    return true;
  } catch (err) {
    logger.error('tracking', 'Failed to publish event', {
      order_id: orderId,
      error: err.message,
    });
    return false;
  }
}

export const publishOrderUpdate = publishOrderEvent;
export const publishOrderTrackingEvent = publishOrderEvent;

/**
 * Handle an incoming Redis Pub/Sub tracking message and fan it out to local SSE listeners.
 * Enriches events missing `eta_seconds` using `computeOrderEta`.
 * @param {string} channel
 * @param {string} rawMessage
 */
async function handlePubSubMessage(channel, rawMessage) {
  if (!channel || !channel.startsWith(CHANNEL_PREFIX)) {
    return;
  }

  const orderId = channel.slice(CHANNEL_PREFIX.length);
  const streams = activeStreams.get(orderId);
  if (!streams || streams.size === 0) {
    return;
  }

  let event;
  try {
    event = JSON.parse(rawMessage);
  } catch (err) {
    logger.warn('tracking', 'Ignoring malformed Pub/Sub message', {
      channel,
      error: err.message,
    });
    return;
  }

  try {
    const eventType = event.type ?? 'status';
    const incomingLocation = event.rider_location ?? event.location ?? null;
    const statusChanged = eventType === 'status' || eventType === 'assignment' || Boolean(event.status);

    if (statusChanged) {
      orderContextCache.delete(orderId);
    }

    let status = event.status;
    let riderId = event.rider_id;
    let riderLocation = incomingLocation;
    let etaSeconds = event.eta_seconds;
    let distanceKm = event.distance_km;

    if (TERMINAL_STATUSES.has(status)) {
      etaSeconds = 0;
      distanceKm = 0;
    } else if (
      status === undefined ||
      etaSeconds === undefined ||
      distanceKm === undefined
    ) {
      const ctx = await getOrderContext(orderId, { forceRefresh: statusChanged });
      if (ctx) {
        const effectiveOrder = {
          ...ctx.order,
          ...(status !== undefined ? { status } : {}),
          ...(riderId !== undefined ? { rider_id: riderId } : {}),
        };
        status = effectiveOrder.status;
        riderId = effectiveOrder.rider_id ?? null;

        if (!riderLocation && riderId) {
          const live = await getRiderLocationFromRedis(riderId);
          riderLocation = live.location;
        }

        const eta = computeOrderEta({
          order: effectiveOrder,
          restaurant: ctx.restaurant,
          riderLocation,
        });
        etaSeconds = eta.eta_seconds;
        distanceKm = eta.distance_km;
      } else {
        etaSeconds = Number.isFinite(etaSeconds) ? etaSeconds : 0;
        distanceKm = Number.isFinite(distanceKm) ? distanceKm : 0;
      }
    }

    const frame = {
      type: eventType,
      order_id: orderId,
      status,
      ...(event.payment_status !== undefined ? { payment_status: event.payment_status } : {}),
      rider_id: riderId ?? null,
      rider_location: riderLocation ?? null,
      eta_seconds: etaSeconds,
      distance_km: distanceKm,
      updated_at: event.updated_at ?? new Date().toISOString(),
    };

    const currentStreams = activeStreams.get(orderId);
    if (!currentStreams || currentStreams.size === 0) {
      return;
    }

    for (const res of [...currentStreams]) {
      writeSseData(res, frame);
    }

    if (TERMINAL_STATUSES.has(status)) {
      const toClose = [...currentStreams];
      activeStreams.delete(orderId);
      orderContextCache.delete(orderId);
      for (const res of toClose) {
        clearStreamTimer(res);
        if (!res.writableEnded && !res.destroyed) {
          res.end();
        }
      }
      try {
        await redisSub.unsubscribe(REDIS_KEYS.orderTrackChannel(orderId));
      } catch (err) {
        logger.error('tracking', 'Failed to unsubscribe terminal order', {
          order_id: orderId,
          error: err.message,
        });
      }
    }
  } catch (err) {
    logger.error('tracking', 'Error processing Pub/Sub message', {
      order_id: orderId,
      error: err.message,
    });
  }
}

/**
 * Initialize the single shared `redisSub` message listener. Idempotent.
 */
export async function initTrackingSubscriber() {
  if (subscriberInitialized) {
    return;
  }
  subscriberInitialized = true;
  redisSub.on('message', (channel, message) => {
    void handlePubSubMessage(channel, message);
  });
}

/**
 * Register an SSE response stream on the shared Redis subscriber hub.
 * Subscribes to `order:track:{orderId}` only when the first local listener attaches.
 *
 * @param {string} orderId
 * @param {import('express').Response} res
 */
export async function subscribeToOrder(orderId, res) {
  await initTrackingSubscriber();

  let streams = activeStreams.get(orderId);
  const isFirst = !streams;
  if (!streams) {
    streams = new Set();
    activeStreams.set(orderId, streams);
  }
  streams.add(res);

  if (isFirst) {
    await redisSub.subscribe(REDIS_KEYS.orderTrackChannel(orderId));
  }
}

/**
 * Unregister an SSE response stream and unsubscribe from Redis when no listeners remain.
 *
 * @param {string} orderId
 * @param {import('express').Response} res
 */
export async function unsubscribeFromOrder(orderId, res) {
  clearStreamTimer(res);

  const streams = activeStreams.get(orderId);
  if (!streams) {
    return;
  }

  streams.delete(res);
  if (streams.size === 0) {
    activeStreams.delete(orderId);
    orderContextCache.delete(orderId);
    try {
      await redisSub.unsubscribe(REDIS_KEYS.orderTrackChannel(orderId));
    } catch (err) {
      logger.error('tracking', 'Failed to unsubscribe order', {
        order_id: orderId,
        error: err.message,
      });
    }
  }
}

/**
 * Verify caller has permission to track the given order.
 * Allows: admin, owning customer, owning restaurant, or assigned rider.
 * @param {Record<string, any>} order
 * @param {{ id: string, role: string }} actor
 */
function assertCanTrackOrder(order, actor) {
  if (actor.role === ROLES.ADMIN) return;
  if (actor.role === ROLES.CUSTOMER && order.customer_id === actor.id) return;
  if (actor.role === ROLES.RESTAURANT && order.restaurant_id === actor.id) return;
  if (actor.role === ROLES.RIDER && order.rider_id === actor.id) return;

  throw new AppError(403, 'FORBIDDEN', 'You do not have permission to track this order');
}

/**
 * Open an SSE tracking stream for `GET /api/orders/:id/track`.
 *
 * @param {{
 *   orderId: string,
 *   actor: { id: string, role: string },
 *   req: import('express').Request,
 *   res: import('express').Response,
 * }} params
 */
export async function openTrackingStream({ orderId, actor, req, res }) {
  const ctx = await getOrderContext(orderId, { forceRefresh: true });
  if (!ctx) {
    throw new AppError(404, 'ORDER_NOT_FOUND', 'Order not found');
  }

  assertCanTrackOrder(ctx.order, actor);

  const liveRider = ctx.order.rider_id
    ? await getRiderLocationFromRedis(ctx.order.rider_id)
    : { location: null, online: false };

  const eta = computeOrderEta({
    order: ctx.order,
    restaurant: ctx.restaurant,
    riderLocation: liveRider.location,
  });

  // Cloud-proxy-safe SSE headers (prevents nginx/Railway/Render buffering).
  res.setHeader('Content-Type', 'text/event-stream');
  res.setHeader('Cache-Control', 'no-cache, no-transform');
  res.setHeader('Connection', 'keep-alive');
  res.setHeader('X-Accel-Buffering', 'no');
  res.flushHeaders();

  writeSseData(res, {
    type: 'snapshot',
    order_id: ctx.order.id,
    status: ctx.order.status,
    payment_status: ctx.order.payment_status,
    rider_id: ctx.order.rider_id ?? null,
    rider_location: liveRider.location,
    eta_seconds: eta.eta_seconds,
    distance_km: eta.distance_km,
    updated_at: ctx.order.updated_at ?? new Date().toISOString(),
  });

  if (TERMINAL_STATUSES.has(ctx.order.status)) {
    res.end();
    return;
  }

  await subscribeToOrder(orderId, res);

  const heartbeat = setInterval(() => {
    if (res.writableEnded || res.destroyed) {
      clearStreamTimer(res);
      return;
    }
    res.write(': keep-alive\n\n');
  }, SSE_KEEPALIVE_INTERVAL_MS);
  heartbeat.unref?.();
  streamTimers.set(res, heartbeat);

  let cleanedUp = false;
  const cleanup = () => {
    if (cleanedUp) return;
    cleanedUp = true;
    void unsubscribeFromOrder(orderId, res);
  };

  res.on('close', cleanup);
  req.on('aborted', cleanup);
}

/**
 * Close all open SSE streams, clear keep-alive timers, clear cache, and reset subscriber state.
 */
export async function closeTrackingHub() {
  const orderIds = [...activeStreams.keys()];

  for (const streams of activeStreams.values()) {
    for (const res of streams) {
      clearStreamTimer(res);
      try {
        if (!res.writableEnded && !res.destroyed) {
          res.end();
        }
      } catch {
        // Ignore already-closed stream errors during shutdown.
      }
    }
  }

  activeStreams.clear();
  orderContextCache.clear();

  for (const timer of streamTimers.values()) {
    clearInterval(timer);
  }
  streamTimers.clear();

  if (orderIds.length > 0) {
    try {
      await redisSub.unsubscribe(...orderIds.map((id) => REDIS_KEYS.orderTrackChannel(id)));
    } catch {
      // Ignore unsubscribe failures if Redis is already closing.
    }
  }
}

export const closeAllTrackingStreams = closeTrackingHub;
