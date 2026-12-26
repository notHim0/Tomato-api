const EARTH_RADIUS_KM = 6371;

// Default city-delivery ETA assumptions (matches architecture.md).
export const DEFAULT_AVERAGE_SPEED_KMH = 22;
export const DEFAULT_ROAD_WINDING_FACTOR = 1.3;

/**
 * Convert degrees to radians.
 * @param {number} degrees
 * @returns {number}
 */
function toRadians(degrees) {
  return (degrees * Math.PI) / 180;
}

/**
 * Compute great-circle Haversine distance in kilometers between two coordinates.
 * @param {number} lat1
 * @param {number} lng1
 * @param {number} lat2
 * @param {number} lng2
 * @returns {number} Distance in kilometers
 */
export function haversineDistanceKm(lat1, lng1, lat2, lng2) {
  const dLat = toRadians(lat2 - lat1);
  const dLng = toRadians(lng2 - lng1);

  const a =
    Math.sin(dLat / 2) * Math.sin(dLat / 2) +
    Math.cos(toRadians(lat1)) *
      Math.cos(toRadians(lat2)) *
      Math.sin(dLng / 2) *
      Math.sin(dLng / 2);

  const c = 2 * Math.atan2(Math.sqrt(a), Math.sqrt(1 - a));
  return EARTH_RADIUS_KM * c;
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

  const straightLineKm = haversineDistanceKm(fromLat, fromLng, toLat, toLng);
  const adjustedKm = straightLineKm * roadFactor;
  const etaSeconds = Math.max(0, Math.round((adjustedKm / speedKmh) * 3600));

  return {
    distanceKm: Number(straightLineKm.toFixed(3)),
    etaSeconds,
  };
}
