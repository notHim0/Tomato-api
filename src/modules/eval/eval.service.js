import { withTransaction } from '../../config/db.js';
import { ROLES, signToken } from '../../middleware/auth.js';

const MAX_OFFSET_METERS = 200;
const METERS_PER_DEGREE_LAT = 111_320;

/**
 * Clamp a number between min and max.
 * @param {number} value
 * @param {number} min
 * @param {number} max
 */
function clamp(value, min, max) {
  return Math.min(max, Math.max(min, value));
}

/**
 * Compute a random coordinate within ~200m of the given centroid.
 * @param {{ lat: number, lng: number }} near
 * @returns {{ lat: number, lng: number }}
 */
function jitterCoordinate(near) {
  const angle = Math.random() * 2 * Math.PI;
  const distanceMeters = Math.random() * MAX_OFFSET_METERS;
  const dLat = (distanceMeters * Math.sin(angle)) / METERS_PER_DEGREE_LAT;
  const cosLat = Math.max(0.01, Math.cos((near.lat * Math.PI) / 180));
  const dLng = (distanceMeters * Math.cos(angle)) / (METERS_PER_DEGREE_LAT * cosLat);

  return {
    lat: Number(clamp(near.lat + dLat, -90, 90).toFixed(6)),
    lng: Number(clamp(near.lng + dLng, -180, 180).toFixed(6)),
  };
}

/**
 * Batch-insert users of a single role inside an active transaction.
 * @param {import('pg').PoolClient} client
 * @param {'rider'|'restaurant'|'customer'} role
 * @param {number} count
 * @param {number} capacity
 * @returns {Promise<Array<{ id: string, capacity: number }>>}
 */
async function insertUsersBatch(client, role, count, capacity) {
  if (count <= 0) {
    return [];
  }

  const values = [];
  const placeholders = [];

  for (let i = 0; i < count; i += 1) {
    const base = i * 4;
    placeholders.push(`($${base + 1}, $${base + 2}, $${base + 3}, $${base + 4})`);
    values.push(role, `eval-${role}-${i + 1}`, capacity, 0);
  }

  const { rows } = await client.query(
    `INSERT INTO users (role, name, capacity, active_order_count)
     VALUES ${placeholders.join(', ')}
     RETURNING id, capacity`,
    values,
  );

  return rows;
}

/**
 * @typedef {Object} SeedActorsInput
 * @property {number} riders
 * @property {number} restaurants
 * @property {number} customers
 * @property {{ lat: number, lng: number }} near
 * @property {number} rider_capacity
 */

/**
 * @typedef {Object} SeedActorsOutput
 * @property {Array<{ id: string, token: string, capacity: number }>} riders
 * @property {Array<{ id: string, token: string }>} restaurants
 * @property {Array<{ id: string, token: string }>} customers
 */

/**
 * Seed rider, restaurant, and customer actors in PostgreSQL near `near`
 * and return freshly signed JWTs for automated evaluation runs.
 * Riders are intentionally NOT marked online in Redis until they ping `/api/riders/:id/location`.
 *
 * @param {SeedActorsInput} input
 * @returns {Promise<SeedActorsOutput>}
 */
export async function seedActors(input) {
  const { riders: riderCount, restaurants: restaurantCount, customers: customerCount, near, rider_capacity: riderCapacity } = input;

  return withTransaction(async (client) => {
    const insertedRiders = await insertUsersBatch(client, ROLES.RIDER, riderCount, riderCapacity);
    const insertedRestaurantUsers = await insertUsersBatch(
      client,
      ROLES.RESTAURANT,
      restaurantCount,
      0,
    );

    if (insertedRestaurantUsers.length > 0) {
      const restValues = [];
      const restPlaceholders = [];
      for (let i = 0; i < insertedRestaurantUsers.length; i += 1) {
        const coords = jitterCoordinate(near);
        const base = i * 3;
        restPlaceholders.push(`($${base + 1}, $${base + 2}, $${base + 3})`);
        restValues.push(insertedRestaurantUsers[i].id, coords.lat, coords.lng);
      }

      await client.query(
        `INSERT INTO restaurants (id, lat, lng)
         VALUES ${restPlaceholders.join(', ')}`,
        restValues,
      );
    }

    const insertedCustomers = await insertUsersBatch(client, ROLES.CUSTOMER, customerCount, 0);

    return {
      riders: insertedRiders.map((row) => ({
        id: row.id,
        token: signToken({ id: row.id, role: ROLES.RIDER }),
        capacity: Number(row.capacity),
      })),
      restaurants: insertedRestaurantUsers.map((row) => ({
        id: row.id,
        token: signToken({ id: row.id, role: ROLES.RESTAURANT }),
      })),
      customers: insertedCustomers.map((row) => ({
        id: row.id,
        token: signToken({ id: row.id, role: ROLES.CUSTOMER }),
      })),
    };
  });
}
