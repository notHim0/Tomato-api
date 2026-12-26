import * as evalService from './eval.service.js';

/**
 * POST /api/eval/actors
 * Input:  { riders, restaurants, customers, near: { lat, lng }, rider_capacity }
 * Output: { riders: [{ id, token, capacity }], restaurants: [{ id, token }], customers: [{ id, token }] }
 */
export async function seedActors(req, res) {
  const result = await evalService.seedActors(req.body);
  return res.status(201).json(result);
}
