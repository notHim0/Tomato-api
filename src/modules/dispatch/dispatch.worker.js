import { Worker } from 'bullmq';
import { createBullConnection } from '../../config/redis.js';
import { logger } from '../../utils/logger.js';
import { DISPATCH_JOBS, DISPATCH_QUEUE_NAME } from './dispatch.queue.js';
import * as dispatchService from './dispatch.service.js';

/** @type {Worker | null} */
let workerInstance = null;
/** @type {import('ioredis').default | null} */
let workerConnection = null;

/**
 * Route BullMQ dispatch jobs to domain service handlers.
 * @param {import('bullmq').Job} job
 */
async function handleDispatchJob(job) {
  switch (job.name) {
    case DISPATCH_JOBS.DISPATCH_ORDER:
      return dispatchService.dispatchOrder(job.data);

    case DISPATCH_JOBS.EXPIRE_OFFER:
      return dispatchService.expireOffer(job.data);

    default:
      throw new Error(`Unknown dispatch job type: ${job.name}`);
  }
}

/**
 * Start the BullMQ dispatch worker inside the modular monolith process.
 * Uses a dedicated blocking-safe ioredis connection (`maxRetriesPerRequest: null`).
 * @returns {Worker}
 */
export function startDispatchWorker() {
  if (workerInstance) {
    return workerInstance;
  }

  workerConnection = createBullConnection('bullmq-dispatch-worker');

  workerInstance = new Worker(DISPATCH_QUEUE_NAME, handleDispatchJob, {
    connection: workerConnection,
    concurrency: 10,
  });

  workerInstance.on('failed', (job, err) => {
    logger.error('dispatch-worker', 'Job failed', {
      job_name: job?.name,
      job_id: job?.id,
      error: err.message,
    });
  });

  workerInstance.on('error', (err) => {
    logger.error('dispatch-worker', 'Worker error', { error: err.message });
  });

  return workerInstance;
}

/**
 * Stop the BullMQ dispatch worker and close its dedicated Redis connection cleanly.
 */
export async function stopDispatchWorker() {
  if (workerInstance) {
    await workerInstance.close();
    workerInstance = null;
  }
  if (workerConnection) {
    if (
      workerConnection.status === 'wait' ||
      workerConnection.status === 'end' ||
      workerConnection.status === 'close'
    ) {
      workerConnection.disconnect();
    } else {
      try {
        await workerConnection.quit();
      } catch {
        workerConnection.disconnect();
      }
    }
    workerConnection = null;
  }
}
