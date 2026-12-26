import jwt from 'jsonwebtoken';
import { env } from '../config/env.js';
import { AppError } from './errorHandler.js';

/**
 * Valid RBAC roles across Tomato.
 */
export const ROLES = Object.freeze({
  CUSTOMER: 'customer',
  RESTAURANT: 'restaurant',
  RIDER: 'rider',
  ADMIN: 'admin',
});

/**
 * Sign a JWT for an actor.
 * @param {{ sub: string, role: 'customer'|'restaurant'|'rider'|'admin', name?: string }} payload
 * @param {import('jsonwebtoken').SignOptions} [options]
 * @returns {string}
 */
export function signToken(payload, options = {}) {
  return jwt.sign(payload, env.JWT_SECRET, {
    expiresIn: env.JWT_EXPIRES_IN,
    ...options,
  });
}

/**
 * Verify and decode a JWT.
 * @param {string} token
 * @returns {{ sub: string, role: 'customer'|'restaurant'|'rider'|'admin', name?: string, iat?: number, exp?: number }}
 */
export function verifyToken(token) {
  return /** @type {any} */ (jwt.verify(token, env.JWT_SECRET));
}

/**
 * Extract Bearer token from the Authorization header.
 * @param {import('express').Request} req
 * @returns {string | null}
 */
function extractBearerToken(req) {
  const header = req.headers.authorization;
  if (!header || !header.startsWith('Bearer ')) {
    return null;
  }
  const token = header.slice('Bearer '.length).trim();
  return token || null;
}

/**
 * Authenticate incoming requests via `Authorization: Bearer <token>`.
 * Populates `req.user = { id, role, name }`.
 */
export function authenticate(req, _res, next) {
  const token = extractBearerToken(req);
  if (!token) {
    return next(new AppError(401, 'UNAUTHORIZED', 'Missing or malformed Bearer token'));
  }

  try {
    const decoded = verifyToken(token);
    if (!decoded?.sub || !decoded?.role) {
      return next(new AppError(401, 'INVALID_TOKEN', 'Token is missing required claims'));
    }
    req.user = {
      id: decoded.sub,
      role: decoded.role,
      name: decoded.name,
    };
    return next();
  } catch (err) {
    const message =
      err?.name === 'TokenExpiredError' ? 'Authentication token has expired' : 'Invalid authentication token';
    return next(new AppError(401, 'INVALID_TOKEN', message));
  }
}

/**
 * Authorize requests to users whose role is in `roles`.
 * Must be placed after `authenticate`.
 * @param {...('customer'|'restaurant'|'rider'|'admin')} roles
 */
export function requireRole(...roles) {
  const allowed = new Set(roles);
  return (req, _res, next) => {
    if (!req.user) {
      return next(new AppError(401, 'UNAUTHORIZED', 'Authentication required'));
    }
    if (!allowed.has(req.user.role)) {
      return next(
        new AppError(403, 'FORBIDDEN', `Role '${req.user.role}' is not permitted for this resource`, {
          allowedRoles: roles,
        }),
      );
    }
    return next();
  };
}
