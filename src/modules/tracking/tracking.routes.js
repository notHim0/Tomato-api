import { Router } from 'express';
import { ROLES, verifyToken } from '../../middleware/auth.js';
import { AppError } from '../../middleware/errorHandler.js';
import { validate } from '../../middleware/validate.js';
import { orderIdParamSchema } from '../orders/orders.schemas.js';
import * as trackingController from './tracking.controller.js';

const router = Router();
const VALID_ROLES = new Set(Object.values(ROLES));

/**
 * Authenticate SSE connections via either `Authorization: Bearer <token>`
 * OR `?token=<jwt>` query parameter (native EventSource cannot send custom headers).
 */
function authenticateSse(req, _res, next) {
  let token = null;

  const authHeader = req.headers.authorization;
  if (typeof authHeader === 'string' && authHeader.trim().length > 0) {
    const parts = authHeader.trim().split(/\s+/);
    if (parts.length === 2 && parts[0].toLowerCase() === 'bearer' && parts[1]) {
      token = parts[1];
    } else {
      return next(new AppError(401, 'UNAUTHORIZED', 'Missing or malformed Bearer token'));
    }
  } else if (typeof req.query?.token === 'string' && req.query.token.trim().length > 0) {
    token = req.query.token.trim();
  }

  if (!token) {
    return next(new AppError(401, 'UNAUTHORIZED', 'Missing Bearer token or token query parameter'));
  }

  try {
    const decoded = verifyToken(token);
    const userId = decoded?.sub ?? decoded?.id;
    if (!userId || !VALID_ROLES.has(decoded?.role)) {
      return next(new AppError(401, 'UNAUTHORIZED', 'Token is missing valid identity claims'));
    }
    req.user = {
      id: userId,
      role: decoded.role,
    };
    return next();
  } catch (err) {
    const message =
      err?.name === 'TokenExpiredError'
        ? 'Authentication token has expired'
        : 'Invalid authentication token';
    return next(new AppError(401, 'UNAUTHORIZED', message));
  }
}

router.get(
  '/:id/track',
  authenticateSse,
  validate({ params: orderIdParamSchema }),
  trackingController.streamOrderTracking,
);

export default router;
