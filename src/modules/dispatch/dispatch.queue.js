import { Queue } from 'bullmq';
import { bullConnection } from '../../config/redis.js';
import { env } from '../../config/env.js';

export const DISPATCH_QUEUE_NAME = 'tomato-dispatch';

export const DISPATCH_JOBS = Object.freeze({
  DISPATCH_ORDER: 'dispatch-order',
  EXPIRE_OFFER: 'expire-offer',
});

/** @type {Queue | null} */
let dispatchQueueInstance = null;

/**
 * Lazily return the singleton BullMQ dispatch queue.
 * Uses the dedicated `bullConnection` (`maxRetriesPerRequest: null`).
 * @returns {Queue}
 */
export function getDispatchQueue() {
  if (!dispatchQueueInstance) {
    dispatchQueueInstance = new Queue(DISPATCH_QUEUE_NAME, {
      connection: bullConnection,
      defaultJobOptions: {
        attempts: 3,
        backoff: {
          type: 'exponential',
          delay: 1_000,
        },
        removeOnComplete: 500,
        removeOnFail: 500,
      },
    });
  }
  return dispatchQueueInstance;
}

/**
 * Enqueue an async dispatch job for an order (never run dispatch inside HTTP handlers).
 *
 * @param {string} orderId
 * @param {{ excludedRiderIds?: string[], attempt?: number, delayMs?: number }} [options]
 */
export async function enqueueDispatch(
  orderId,
  { excludedRiderIds = [], attempt = 1, delayMs = 0 } = {},
) {
  const queue = getDispatchQueue();
  const payload = {
    orderId,
    excludedRiderIds,
    attempt,
  };
  const jobId = `dispatch-${orderId}-a${attempt}-ex${excludedRiderIds.length}`;

  return queue.add(DISPATCH_JOBS.DISPATCH_ORDER, payload, {
    jobId,
    delay: delayMs,
    removeOnComplete: 500,
    removeOnFail: 500,
  });
}

/**
 * Schedule a delayed offer-expiration job (default `env.OFFER_TIMEOUT_MS`).
 *
 * @param {string} offerId
 * @param {string} orderId
 * @param {string} riderId
 * @param {number} [delayMs]
 */
export async function scheduleOfferExpiry(
  offerId,
  orderId,
  riderId,
  delayMs = env.OFFER_TIMEOUT_MS,
) {
  const queue = getDispatchQueue();
  return queue.add(
    DISPATCH_JOBS.EXPIRE_OFFER,
    { offerId, orderId, riderId },
    {
      delay: delayMs,
      jobId: `expire-${offerId}`,
      removeOnComplete: 500,
      removeOnFail: 500,
    },
  );
}

/**
 * Close the BullMQ queue during graceful shutdown.
 */
export async function closeDispatchQueue() {
  if (dispatchQueueInstance) {
    await dispatchQueueInstance.close();
    dispatchQueueInstance = null;
  }
}
