const EARTH_RADIUS_KM = 6371;

// Default city-delivery ETA assumptions (matches architecture.md).
export const DEFAULT_AVERAGE_SPEED_KMH = 22;
export const DEFAULT_ROAD_WINDING_FACTOR = 1.3;
export const MIN_ACTIVE_TRANSIT_ETA_SECONDS = 60;
export const ARRIVAL_THRESHOLD_KM = 0.05; // 50 meters
export const ASSIGNED_PICKUP_BUFFER_SECONDS = 120;
export const ASSIGNED_NO_LOC_BUFFER_SECONDS = 300;
export const UNASSIGNED_PREP_BUFFER_SECONDS = 600;

/**
 * Convert degrees to radians.
 * @param {number} degrees
 * @returns {number}
 */
function toRadians(degrees) {
  return (degrees * Math.PI) / 180;
}

/**
 * Check whether an object holds finite numeric latitude and longitude.
 * @param {{ lat?: unknown, lng?: unknown } | null | undefined} point
 * @returns {boolean}
 */
function hasValidCoords(point) {
  if (!point || typeof point !== 'object') return false;
  const lat = Number(point.lat);
  const lng = Number(point.lng);
  return Number.isFinite(lat) && Number.isFinite(lng);
}

/**
 * Compute great-circle Haversine distance in kilometers between two coordinates.
 * @param {number} lat1
 * @param {number} lng1
 * @param {number} lat2
 * @param {number} lng2
 * @returns {number} Distance in kilometers
 */
export function haversineKm(lat1, lng1, lat2, lng2) {
  const nLat1 = Number(lat1);
  const nLng1 = Number(lng1);
  const nLat2 = Number(lat2);
  const nLng2 = Number(lng2);

  if (
    !Number.isFinite(nLat1) ||
    !Number.isFinite(nLng1) ||
    !Number.isFinite(nLat2) ||
    !Number.isFinite(nLng2)
  ) {
    return 0;
  }

  const dLat = toRadians(nLat2 - nLat1);
  const dLng = toRadians(nLng2 - nLng1);

  const a =
    Math.sin(dLat / 2) * Math.sin(dLat / 2) +
    Math.cos(toRadians(nLat1)) *
      Math.cos(toRadians(nLat2)) *
      Math.sin(dLng / 2) *
      Math.sin(dLng / 2);

  const clamped = Math.min(1, Math.max(0, a));
  const c = 2 * Math.atan2(Math.sqrt(clamped), Math.sqrt(1 - clamped));
  return EARTH_RADIUS_KM * c;
}

export const haversineDistanceKm = haversineKm;

/**
 * Compute raw travel seconds and straight-line distance for a single leg.
 * @param {{ lat: number, lng: number }} from
 * @param {{ lat: number, lng: number }} to
 * @param {{ speedKmh?: number, roadFactor?: number }} [options]
 */
function computeTravelLeg(from, to, options = {}) {
  if (!hasValidCoords(from) || !hasValidCoords(to)) {
    return { distanceKm: 0, seconds: 0 };
  }
  const speedKmh = options.speedKmh ?? DEFAULT_AVERAGE_SPEED_KMH;
  const roadFactor = options.roadFactor ?? DEFAULT_ROAD_WINDING_FACTOR;
  const distanceKm = haversineKm(from.lat, from.lng, to.lat, to.lng);
  const adjustedKm = distanceKm * roadFactor;
  const seconds = (adjustedKm / speedKmh) * 3600;
  return { distanceKm, seconds };
}

/**
 * Normalize ETA output so it is never NaN, Infinity, or negative.
 * @param {number} etaSeconds
 * @param {number} distanceKm
 * @returns {{ eta_seconds: number, distance_km: number }}
 */
function finalizeEta(etaSeconds, distanceKm) {
  const safeEta = Number.isFinite(etaSeconds) ? Math.max(0, Math.round(etaSeconds)) : 0;
  const safeDist = Number.isFinite(distanceKm)
    ? Number(Math.max(0, distanceKm).toFixed(2))
    : 0;
  return {
    eta_seconds: safeEta,
    distance_km: safeDist,
  };
}

/**
 * Compute deterministic order ETA and distance based on lifecycle status,
 * restaurant coordinates, delivery coordinates, and optional live rider location.
 *
 * Assumptions: 22 km/h city average speed, 1.3x road-winding factor,
 * minimum 60s while actively in transit unless distance < 50m.
 *
 * @param {{
 *   order: { status: string, rider_id?: string | null, delivery_lat?: number, delivery_lng?: number },
 *   restaurant?: { lat?: number, lng?: number } | null,
 *   riderLocation?: { lat?: number, lng?: number } | null,
 * }} params
 * @returns {{ eta_seconds: number, distance_km: number }}
 */
export function computeOrderEta({ order, restaurant, riderLocation }) {
  const status = order?.status;
  if (!status || status === 'DELIVERED' || status === 'CANCELLED') {
    return { eta_seconds: 0, distance_km: 0 };
  }

  const delivery = {
    lat: Number(order.delivery_lat),
    lng: Number(order.delivery_lng),
  };
  const restCoords = hasValidCoords(restaurant)
    ? { lat: Number(restaurant.lat), lng: Number(restaurant.lng) }
    : null;
  const riderCoords = hasValidCoords(riderLocation)
    ? { lat: Number(riderLocation.lat), lng: Number(riderLocation.lng) }
    : null;

  if (status === 'PICKED_UP') {
    const origin = riderCoords ?? restCoords;
    if (!origin || !hasValidCoords(delivery)) {
      return { eta_seconds: 0, distance_km: 0 };
    }
    const leg = computeTravelLeg(origin, delivery);
    const etaSeconds =
      leg.distanceKm >= ARRIVAL_THRESHOLD_KM
        ? Math.max(MIN_ACTIVE_TRANSIT_ETA_SECONDS, Math.round(leg.seconds))
        : Math.round(leg.seconds);
    return finalizeEta(etaSeconds, leg.distanceKm);
  }

  if (status === 'READY' && order.rider_id) {
    if (riderCoords && restCoords && hasValidCoords(delivery)) {
      const toRestaurant = computeTravelLeg(riderCoords, restCoords);
      const toDelivery = computeTravelLeg(restCoords, delivery);
      const totalDistance = toRestaurant.distanceKm + toDelivery.distanceKm;
      const totalSeconds =
        toRestaurant.seconds + toDelivery.seconds + ASSIGNED_PICKUP_BUFFER_SECONDS;
      return finalizeEta(totalSeconds, totalDistance);
    }

    if (restCoords && hasValidCoords(delivery)) {
      const leg = computeTravelLeg(restCoords, delivery);
      return finalizeEta(leg.seconds + ASSIGNED_NO_LOC_BUFFER_SECONDS, leg.distanceKm);
    }

    return finalizeEta(ASSIGNED_NO_LOC_BUFFER_SECONDS, 0);
  }

  // PLACED, ACCEPTED, or READY (unassigned).
  if (restCoords && hasValidCoords(delivery)) {
    const leg = computeTravelLeg(restCoords, delivery);
    return finalizeEta(leg.seconds + UNASSIGNED_PREP_BUFFER_SECONDS, leg.distanceKm);
  }

  return finalizeEta(UNASSIGNED_PREP_BUFFER_SECONDS, 0);
}

/**
 * Estimate travel time in seconds using Haversine distance adjusted by a
 * city road-winding multiplier and average rider speed.
 *
 * @param {number} fromLat
 * @param {number} fromLng
 * @param {number} toLat
 * @param {number} toLng
 * @param {{ speedKmh?: number, roadFactor?: number }} [options]
 * @returns {{ distanceKm: number, etaSeconds: number }}
 */
export function estimateEtaSeconds(fromLat, fromLng, toLat, toLng, options = {}) {
  const speedKmh = options.speedKmh ?? DEFAULT_AVERAGE_SPEED_KMH;
  const roadFactor = options.roadFactor ?? DEFAULT_ROAD_WINDING_FACTOR;

  const straightLineKm = haversineKm(fromLat, fromLng, toLat, toLng);
  const adjustedKm = straightLineKm * roadFactor;
  const etaSeconds = Math.max(0, Math.round((adjustedKm / speedKmh) * 3600));

  return {
    distanceKm: Number(straightLineKm.toFixed(3)),
    etaSeconds,
  };
}
