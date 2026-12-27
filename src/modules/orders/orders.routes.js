import { Router } from 'express';
import { authenticate, requireRole, ROLES } from '../../middleware/auth.js';
import { highThroughputOrdersRateLimiter } from '../../middleware/rateLimit.js';
import { validate } from '../../middleware/validate.js';
import {
  createOrderBodySchema,
  idempotencyHeaderSchema,
  orderIdParamSchema,
  updateOrderStatusBodySchema,
} from './orders.schemas.js';
import * as ordersController from './orders.controller.js';

const router = Router();

router.post(
  '/',
  authenticate,
  requireRole(ROLES.CUSTOMER, ROLES.ADMIN),
  highThroughputOrdersRateLimiter,
  validate({ headers: idempotencyHeaderSchema, body: createOrderBodySchema }),
  ordersController.createOrder,
);

router.get(
  '/:id',
  authenticate,
  requireRole(ROLES.CUSTOMER, ROLES.RESTAURANT, ROLES.RIDER, ROLES.ADMIN),
  validate({ params: orderIdParamSchema }),
  ordersController.getOrderById,
);

router.post(
  '/:id/status',
  authenticate,
  requireRole(ROLES.CUSTOMER, ROLES.RESTAURANT, ROLES.RIDER, ROLES.ADMIN),
  validate({ params: orderIdParamSchema, body: updateOrderStatusBodySchema }),
  ordersController.updateOrderStatus,
);

export default router;
