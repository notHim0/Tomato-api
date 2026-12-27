import { ZodError } from 'zod';
import { env } from '../config/env.js';
import { logger } from '../utils/logger.js';

/**
 * Application error mapped cleanly into the standard JSON error envelope.
 */
export class AppError extends Error {
  /**
   * @param {number} statusCode
   * @param {string} code
   * @param {string} message
   * @param {unknown} [details=null]
   */
  constructor(statusCode, code, message, details = null) {
    super(message);
    this.name = 'AppError';
    this.statusCode = statusCode;
    this.code = code;
    this.details = details;
    this.isOperational = true;
    Error.captureStackTrace?.(this, AppError);
  }
}

/**
 * Format the consistent JSON error envelope.
 * @param {string} code
 * @param {string} message
 * @param {unknown} [details=null]
 */
export function buildErrorEnvelope(code, message, details = null) {
  return {
    error: {
      code,
      message,
      details: details ?? null,
    },
  };
}

/**
 * 404 handler for unmatched routes (Express 5-safe: no '*' path pattern).
 */
export function notFoundHandler(req, _res, next) {
  // Strip query string so accidental query params (e.g. `?token=`) are not echoed back.
  const safePath = (req.originalUrl || req.url || '').split('?')[0];
  next(new AppError(404, 'NOT_FOUND', `Route ${req.method} ${safePath} not found`));
}

/**
 * Central Express 5 error-handling middleware.
 * Normalizes AppError, ZodError, malformed JSON errors, and unexpected 500s.
 * Never leaks stack traces or internal DB details in production responses.
 */
export function errorHandler(err, req, res, next) {
  if (res.headersSent) {
    return next(err);
  }

  if (err instanceof AppError) {
    return res
      .status(err.statusCode)
      .json(buildErrorEnvelope(err.code, err.message, err.details));
  }

  if (err instanceof ZodError) {
    const details = err.issues.map((issue) => ({
      path: issue.path.join('.'),
      message: issue.message,
      code: issue.code,
    }));
    return res
      .status(400)
      .json(buildErrorEnvelope('VALIDATION_ERROR', 'Request validation failed', details));
  }

  // Malformed JSON body thrown by express.json()
  if (err instanceof SyntaxError && err.status === 400 && 'body' in err) {
    return res
      .status(400)
      .json(buildErrorEnvelope('INVALID_JSON', 'Request body contains invalid JSON'));
  }

  // Payload too large from express.json()
  if (err?.type === 'entity.too.large' || err?.status === 413) {
    return res
      .status(413)
      .json(buildErrorEnvelope('PAYLOAD_TOO_LARGE', 'Request body exceeds allowed size limit'));
  }

  // Map common PostgreSQL integrity/input errors so internal DB messages never leak as 500s.
  if (err?.code === '22P02') {
    return res
      .status(400)
      .json(buildErrorEnvelope('VALIDATION_ERROR', 'Invalid identifier or input format'));
  }
  if (err?.code === '23503') {
    return res
      .status(409)
      .json(buildErrorEnvelope('REFERENCE_CONFLICT', 'Referenced resource does not exist or is in use'));
  }

  logger.error('error', 'Unhandled request error', {
    request_id: req?.id,
    error: err?.message,
    code: err?.code,
    ...(env.NODE_ENV !== 'production' ? { stack: err?.stack } : {}),
  });

  const message =
    env.NODE_ENV === 'production'
      ? 'An unexpected internal error occurred'
      : err?.message || 'An unexpected internal error occurred';

  return res.status(500).json(buildErrorEnvelope('INTERNAL_SERVER_ERROR', message, null));
}
