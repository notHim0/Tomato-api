import { ZodError } from 'zod';
import { env } from '../config/env.js';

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
  next(new AppError(404, 'NOT_FOUND', `Route ${req.method} ${req.originalUrl} not found`));
}

/**
 * Central Express 5 error-handling middleware.
 * Normalizes AppError, ZodError, malformed JSON errors, and unexpected 500s.
 * Never leaks stack traces or internal DB details in production responses.
 */
export function errorHandler(err, _req, res, next) {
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

  console.error('[error]', err);

  const message =
    env.NODE_ENV === 'production'
      ? 'An unexpected internal error occurred'
      : err?.message || 'An unexpected internal error occurred';

  return res.status(500).json(buildErrorEnvelope('INTERNAL_SERVER_ERROR', message, null));
}
