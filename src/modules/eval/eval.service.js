import { AppError } from '../../middleware/errorHandler.js';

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
 *
 * @param {SeedActorsInput} _input
 * @returns {Promise<SeedActorsOutput>}
 */
export async function seedActors(_input) {
  // TODO(Eval / G1 / G2): Inside withTransaction():
  // 1. Insert `riders` into `users` (role='rider', capacity=rider_capacity) and sign JWTs.
  // 2. Insert `restaurants` into `users` (role='restaurant') + `restaurants` table near `near`, and sign JWTs.
  // 3. Insert `customers` into `users` (role='customer') and sign JWTs.
  // 4. Optionally seed initial rider coordinates into Redis GEO (`riders:geo`) + 60s heartbeats if requested,
  //    or let callers/tests push pings via POST /api/riders/:id/location.
  throw new AppError(501, 'NOT_IMPLEMENTED', 'POST /api/eval/actors is not implemented yet');
}
