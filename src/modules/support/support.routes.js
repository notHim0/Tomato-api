import { z } from 'zod';
import { Router } from 'express';
import { authenticate, requireRole, ROLES } from '../../middleware/auth.js';
import { supportRateLimiter } from '../../middleware/rateLimit.js';
import { validate } from '../../middleware/validate.js';
import * as supportController from './support.controller.js';

const router = Router();

const supportAskBodySchema = z
  .object({
    order_id: z.string().uuid('order_id must be a valid UUID').optional(),
    question: z.string().trim().min(1).max(1_000).optional(),
    message: z.string().trim().min(1).max(1_000).optional(),
  })
  .superRefine((data, ctx) => {
    if (!data.question && !data.message) {
      ctx.addIssue({
        code: 'custom',
        path: ['question'],
        message: 'Either question or message must be a non-empty string',
      });
    }
  });

router.post(
  '/ask',
  authenticate,
  requireRole(ROLES.CUSTOMER, ROLES.ADMIN),
  supportRateLimiter,
  validate({ body: supportAskBodySchema }),
  supportController.askSupport,
);

export default router;
