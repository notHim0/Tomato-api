import { AppError } from './errorHandler.js';

/**
 * Zod request validation middleware for body, params, query, and headers.
 *
 * NOTE (Express 5): `req.query` is a read-only getter in Express 5, so parsed
 * values are always stored on `req.validated` without overwriting `req.query`
 * or `req.headers`. `req.body` and `req.params` are also kept in sync with
 * parsed values for convenience.
 *
 * @param {{
 *   body?: import('zod').ZodTypeAny,
 *   params?: import('zod').ZodTypeAny,
 *   query?: import('zod').ZodTypeAny,
 *   headers?: import('zod').ZodTypeAny,
 * }} schemas
 */
export function validate(schemas) {
  return (req, _res, next) => {
    const validated = { ...(req.validated || {}) };
    const issues = [];

    for (const part of ['headers', 'params', 'query', 'body']) {
      const schema = schemas[part];
      if (!schema) continue;

      const result = schema.safeParse(req[part]);
      if (!result.success) {
        for (const issue of result.error.issues) {
          issues.push({
            location: part,
            path: issue.path.join('.'),
            message: issue.message,
            code: issue.code,
          });
        }
        continue;
      }

      validated[part] = result.data;
      if (part === 'body' || part === 'params') {
        req[part] = result.data;
      }
    }

    if (issues.length > 0) {
      return next(new AppError(400, 'VALIDATION_ERROR', 'Request validation failed', issues));
    }

    req.validated = validated;
    return next();
  };
}
