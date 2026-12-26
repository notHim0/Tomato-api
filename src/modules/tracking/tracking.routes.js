import { Router } from 'express';
import { authenticate, requireRole, ROLES } from '../../middleware/auth.js';
import { validate } from '../../middleware/validate.js';
import { orderIdParamSchema } from '../orders/orders.schemas.js';
import * as trackingController from './tracking.controller.js';

const router = Router();

router.get(
  '/:id/track',
  authenticate,
  requireRole(ROLES.CUSTOMER, ROLES.ADMIN),
  validate({ params: orderIdParamSchema }),
  trackingController.streamOrderTracking,
);

export default router;
