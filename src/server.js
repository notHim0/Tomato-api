import { env } from './config/env.js';
import { closeDb } from './config/db.js';
import { closeRedis, connectRedis } from './config/redis.js';
import app from './app.js';
import { closeDispatchQueue } from './modules/dispatch/dispatch.queue.js';
import { startDispatchWorker, stopDispatchWorker } from './modules/dispatch/dispatch.worker.js';
import {
  closeAllTrackingStreams,
  initTrackingSubscriber,
} from './modules/tracking/tracking.service.js';

let server;
let isShuttingDown = false;

async function bootstrap() {
  try {
    await connectRedis();
    await initTrackingSubscriber();
    startDispatchWorker();

    server = app.listen(env.PORT, () => {
      console.log(`[server] Tomato backend listening on http://localhost:${env.PORT}`);
      console.log(`[server] Swagger UI available at http://localhost:${env.PORT}/docs`);
      console.log(`[server] Eval routes enabled: ${env.ENABLE_EVAL_ROUTES}`);
    });
  } catch (err) {
    console.error('[server] Fatal startup error:', err);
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
  console.log(`[server] Received ${signal}. Shutting down gracefully...`);

  const forceExitTimer = setTimeout(() => {
    console.error('[server] Forced shutdown after timeout.');
    process.exit(1);
  }, 10_000);
  forceExitTimer.unref?.();

  try {
    closeAllTrackingStreams();

    if (server) {
      await new Promise((resolve, reject) => {
        server.close((err) => (err ? reject(err) : resolve()));
      });
    }

    await stopDispatchWorker();
    await closeDispatchQueue();
    await closeRedis();
    await closeDb();

    console.log('[server] Graceful shutdown complete.');
    process.exit(exitCode);
  } catch (err) {
    console.error('[server] Error during shutdown:', err);
    process.exit(1);
  }
}

process.on('SIGINT', () => shutdown('SIGINT', 0));
process.on('SIGTERM', () => shutdown('SIGTERM', 0));

bootstrap();
