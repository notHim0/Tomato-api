import * as trackingService from './tracking.service.js';

/**
 * GET /api/orders/:id/track
 * Server-Sent Events (SSE) stream pushing live status, rider coordinates, and dynamic ETA.
 */
export async function streamOrderTracking(req, res) {
  await trackingService.openTrackingStream({
    orderId: req.params.id,
    actor: req.user,
    req,
    res,
  });
}
