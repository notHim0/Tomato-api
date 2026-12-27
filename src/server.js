import { env } from './config/env.js';
import { closeDb } from './config/db.js';
import { closeRedis, connectRedis } from './config/redis.js';
import { logger } from './utils/logger.js';
import app from './app.js';
import { closeDispatchQueue } from './modules/dispatch/dispatch.queue.js';
import { startDispatchWorker, stopDispatchWorker } from './modules/dispatch/dispatch.worker.js';
import {
  closeTrackingHub,
  initTrackingSubscriber,
} from './modules/tracking/tracking.service.js';

let server;
let isShuttingDown = false;

async function bootstrap() {
  try {
    if (env.NODE_ENV === 'production') {
      if (env.CORS_ORIGIN === '*') {
        logger.warn('server', 'CORS_ORIGIN is set to wildcard "*" in production');
      }
      if (env.ENABLE_EVAL_ROUTES) {
        logger.warn('server', 'ENABLE_EVAL_ROUTES is enabled in production');
      }
    }

    await connectRedis();
    await initTrackingSubscriber();
    startDispatchWorker();

    const port = Number(process.env.PORT) || env.PORT;
    server = app.listen(port, '0.0.0.0', () => {
      logger.info('server', 'Tomato backend listening', {
        host: '0.0.0.0',
        port,
        docs_url: `http://localhost:${port}/docs`,
        env: env.NODE_ENV,
        eval_routes_enabled: env.ENABLE_EVAL_ROUTES,
      });
    });

    // Align HTTP keep-alive timeouts above common PaaS reverse-proxy idle timeouts (60s)
    // to prevent intermittent 502 Bad Gateway errors on reused sockets.
    server.keepAliveTimeout = 65_000;
    server.headersTimeout = 66_000;
  } catch (err) {
    logger.error('server', 'Fatal startup error', { error: err?.message, stack: err?.stack });
    await shutdown('STARTUP_FAILURE', 1);
  }
}

/**
 * Gracefully stop HTTP traffic, SSE streams, BullMQ worker & queue, Redis clients, and Postgres pool.
 * @param {string} signal
 * @param {number} [exitCode=0]
 */
async function shutdown(signal, exitCode = 0) {
  if (isShuttingDown) return;
  isShuttingDown = true;
  logger.info('server', `Received ${signal}. Shutting down gracefully...`);

  const forceExitTimer = setTimeout(() => {
    logger.error('server', 'Forced shutdown after timeout');
    process.exit(1);
  }, 10_000);
  forceExitTimer.unref?.();

  try {
    await closeTrackingHub();

    if (server) {
      await new Promise((resolve, reject) => {
        server.close((err) => (err ? reject(err) : resolve()));
      });
    }

    await stopDispatchWorker();
    await closeDispatchQueue();
    await closeRedis();
    await closeDb();

    logger.info('server', 'Graceful shutdown complete');
    process.exit(exitCode);
  } catch (err) {
    logger.error('server', 'Error during shutdown', { error: err?.message });
    process.exit(1);
  }
}

process.on('SIGINT', () => shutdown('SIGINT', 0));
process.on('SIGTERM', () => shutdown('SIGTERM', 0));
process.on('unhandledRejection', (reason) => {
  logger.error('server', 'Unhandled promise rejection', {
    error: reason instanceof Error ? reason.message : String(reason),
  });
});
process.on('uncaughtException', (err) => {
  logger.error('server', 'Uncaught exception — terminating', {
    error: err?.message,
    stack: err?.stack,
  });
  void shutdown('UNCAUGHT_EXCEPTION', 1);
});

bootstrap();
