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

const VALID_ROLES = new Set(Object.values(ROLES));

/**
 * Sign a JWT for an actor containing `{ sub, id, role }`.
 * Accepts either `{ id, role }` or `{ sub, role }`.
 * @param {{ id?: string, sub?: string, role: 'customer'|'restaurant'|'rider'|'admin' }} user
 * @param {import('jsonwebtoken').SignOptions} [options]
 * @returns {string}
 */
export function signToken(user, options = {}) {
  const userId = user?.id ?? user?.sub;
  const role = user?.role;

  if (!userId || !VALID_ROLES.has(role)) {
    throw new Error('Cannot sign token without a valid user id and role');
  }

  return jwt.sign({ sub: userId, id: userId, role }, env.JWT_SECRET, {
    expiresIn: env.JWT_EXPIRES_IN,
    ...options,
  });
}

/**
 * Verify and decode a JWT.
 * @param {string} token
 * @returns {{ sub?: string, id?: string, role: 'customer'|'restaurant'|'rider'|'admin', iat?: number, exp?: number }}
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
  if (!header || typeof header !== 'string') {
    return null;
  }
  const parts = header.trim().split(/\s+/);
  if (parts.length !== 2 || parts[0].toLowerCase() !== 'bearer' || !parts[1]) {
    return null;
  }
  return parts[1];
}

/**
 * Authenticate incoming requests via `Authorization: Bearer <token>`.
 * Attaches `req.user = { id, role }`.
 */
export function authenticate(req, _res, next) {
  const token = extractBearerToken(req);
  if (!token) {
    return next(new AppError(401, 'UNAUTHORIZED', 'Missing or malformed Bearer token'));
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

/**
 * Authorize requests to users whose role is in `allowedRoles`.
 * Must be placed after `authenticate`.
 * @param {...('customer'|'restaurant'|'rider'|'admin')} allowedRoles
 */
export function requireRole(...allowedRoles) {
  const allowed = new Set(allowedRoles);
  return (req, _res, next) => {
    if (!req.user) {
      return next(new AppError(401, 'UNAUTHORIZED', 'Authentication required'));
    }
    if (!allowed.has(req.user.role)) {
      return next(
        new AppError(
          403,
          'FORBIDDEN',
          `Role '${req.user.role}' is not permitted for this resource`,
          { allowedRoles },
        ),
      );
    }
    return next();
  };
}
