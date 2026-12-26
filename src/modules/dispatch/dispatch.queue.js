import { Queue } from 'bullmq';
import { bullConnection } from '../../config/redis.js';
import { env } from '../../config/env.js';

export const DISPATCH_QUEUE_NAME = 'dispatch';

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
        removeOnComplete: 1_000,
        removeOnFail: 5_000,
      },
    });
  }
  return dispatchQueueInstance;
}

/**
 * Enqueue an async dispatch job for an order (never run dispatch inside HTTP handlers).
 *
 * @param {string} orderId
 * @param {{ excludedRiderIds?: string[], attempt?: number }} [options]
 */
export async function enqueueDispatch(orderId, options = {}) {
  const queue = getDispatchQueue();
  const payload = {
    orderId,
    excludedRiderIds: options.excludedRiderIds ?? [],
    attempt: options.attempt ?? 1,
  };

  // TODO(M4): Consider deterministic jobId (e.g. `dispatch:${orderId}:${attempt}`) to dedupe duplicate enqueues.
  return queue.add(DISPATCH_JOBS.DISPATCH_ORDER, payload);
}

/**
 * Schedule a delayed offer-expiration job (default 30,000 ms).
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
  delayMs = env.DISPATCH_OFFER_TTL_SECONDS * 1_000,
) {
  const queue = getDispatchQueue();
  return queue.add(
    DISPATCH_JOBS.EXPIRE_OFFER,
    { offerId, orderId, riderId },
    {
      delay: delayMs,
      jobId: `expire:${offerId}`,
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
