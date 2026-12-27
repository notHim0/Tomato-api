import { Router } from 'express';
import { authenticate, requireRole, ROLES } from '../../middleware/auth.js';
import {
  highThroughputLocationRateLimiter,
  highThroughputOffersRateLimiter,
} from '../../middleware/rateLimit.js';
import { validate } from '../../middleware/validate.js';
import {
  riderIdParamSchema,
  riderLocationBodySchema,
  riderOfferParamSchema,
} from './riders.schemas.js';
import * as ridersController from './riders.controller.js';

const router = Router();

router.post(
  '/:id/location',
  authenticate,
  requireRole(ROLES.RIDER, ROLES.ADMIN),
  highThroughputLocationRateLimiter,
  validate({ params: riderIdParamSchema, body: riderLocationBodySchema }),
  ridersController.updateLocation,
);

router.get(
  '/:id/offers',
  authenticate,
  requireRole(ROLES.RIDER, ROLES.ADMIN),
  highThroughputOffersRateLimiter,
  validate({ params: riderIdParamSchema }),
  ridersController.getOffers,
);

router.post(
  '/:id/offers/:offerId/accept',
  authenticate,
  requireRole(ROLES.RIDER, ROLES.ADMIN),
  validate({ params: riderOfferParamSchema }),
  ridersController.acceptOffer,
);

export default router;
