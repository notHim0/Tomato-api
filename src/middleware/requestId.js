import crypto from 'node:crypto';
import { env } from '../config/env.js';
import { logger } from '../utils/logger.js';

const REQUEST_ID_HEADER = 'x-request-id';
const SAFE_REQUEST_ID = /^[a-zA-Z0-9._-]{1,128}$/;

/**
 * Attach a correlation `req.id` (echoed as `X-Request-Id`) and emit a structured
 * HTTP completion log without ever logging query strings (prevents leaking `?token=` JWTs).
 */
export function requestContext(req, res, next) {
  const incoming = req.headers[REQUEST_ID_HEADER];
  const requestId =
    typeof incoming === 'string' && SAFE_REQUEST_ID.test(incoming.trim())
      ? incoming.trim()
      : crypto.randomUUID();

  req.id = requestId;
  res.setHeader('X-Request-Id', requestId);

  if (env.NODE_ENV === 'test') {
    return next();
  }

  const startMs = process.hrtime.bigint();
  res.on('finish', () => {
    const durationMs = Number(process.hrtime.bigint() - startMs) / 1_000_000;
    // Use pathname only (never originalUrl) so SSE `?token=<jwt>` never enters logs.
    const safePath = (req.originalUrl || req.url || '').split('?')[0];
    const level = res.statusCode >= 500 ? 'error' : res.statusCode >= 400 ? 'warn' : 'info';

    logger[level]('http', `${req.method} ${safePath} ${res.statusCode}`, {
      request_id: requestId,
      method: req.method,
      path: safePath,
      status: res.statusCode,
      duration_ms: Number(durationMs.toFixed(1)),
      ip: req.ip,
      ...(req.user?.id ? { user_id: req.user.id, role: req.user.role } : {}),
    });
  });

  return next();
}
