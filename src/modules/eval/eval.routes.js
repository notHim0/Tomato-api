import { Router } from 'express';
import { z } from 'zod';
import { env } from '../../config/env.js';
import { validate } from '../../middleware/validate.js';
import { AppError } from '../../middleware/errorHandler.js';
import { seedActors } from './eval.controller.js';

const router = Router();

const seedActorsSchema = z.object({
  riders: z.number().int().min(0).max(1_000).default(0),
  restaurants: z.number().int().min(0).max(500).default(0),
  customers: z.number().int().min(0).max(1_000).default(0),
  near: z.object({
    lat: z.number().min(-90).max(90),
    lng: z.number().min(-180).max(180),
  }),
  rider_capacity: z.number().int().min(1).max(100).default(2),
});

function requireEvalEnabled(_req, _res, next) {
  if (!env.ENABLE_EVAL_ROUTES) {
    return next(new AppError(404, 'NOT_FOUND', 'Eval routes are disabled'));
  }
  return next();
}

router.post('/actors', requireEvalEnabled, validate({ body: seedActorsSchema }), seedActors);

export default router;
