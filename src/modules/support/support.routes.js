import { z } from 'zod';
import { Router } from 'express';
import { authenticate, requireRole, ROLES } from '../../middleware/auth.js';
import { validate } from '../../middleware/validate.js';
import * as supportController from './support.controller.js';

const router = Router();

const supportAskBodySchema = z.object({
  order_id: z.string().uuid('order_id must be a valid UUID').optional(),
  question: z.string().trim().min(1, 'question is required').max(1_000),
});

router.post(
  '/ask',
  authenticate,
  requireRole(ROLES.CUSTOMER, ROLES.ADMIN),
  validate({ body: supportAskBodySchema }),
  supportController.askSupport,
);

export default router;
