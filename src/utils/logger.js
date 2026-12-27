import { env } from '../config/env.js';

const LEVEL_PRIORITY = Object.freeze({
  debug: 10,
  info: 20,
  warn: 30,
  error: 40,
});

const minPriority = LEVEL_PRIORITY[env.LOG_LEVEL] ?? LEVEL_PRIORITY.info;
const isProduction = env.NODE_ENV === 'production';

/**
 * Format and emit a structured log entry honoring `env.LOG_LEVEL`.
 * Emits single-line JSON in production (friendly to log aggregators on Railway/Render/Datadog)
 * and concise tagged text in development/test.
 *
 * @param {'debug'|'info'|'warn'|'error'} level
 * @param {string} scope
 * @param {string} message
 * @param {Record<string, unknown>} [meta]
 */
function emit(level, scope, message, meta) {
  if ((LEVEL_PRIORITY[level] ?? 0) < minPriority) {
    return;
  }

  const sink = level === 'error' ? console.error : level === 'warn' ? console.warn : console.log;

  if (isProduction) {
    const record = {
      ts: new Date().toISOString(),
      level,
      scope,
      msg: message,
      ...(meta && Object.keys(meta).length > 0 ? meta : {}),
    };
    sink(JSON.stringify(record));
    return;
  }

  const suffix = meta && Object.keys(meta).length > 0 ? ` ${JSON.stringify(meta)}` : '';
  sink(`[${scope}] ${message}${suffix}`);
}

export const logger = Object.freeze({
  debug: (scope, message, meta) => emit('debug', scope, message, meta),
  info: (scope, message, meta) => emit('info', scope, message, meta),
  warn: (scope, message, meta) => emit('warn', scope, message, meta),
  error: (scope, message, meta) => emit('error', scope, message, meta),
});
