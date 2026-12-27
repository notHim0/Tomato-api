import * as ridersService from './riders.service.js';

/**
 * POST /api/riders/:id/location
 */
export async function updateLocation(req, res) {
  const result = await ridersService.recordRiderLocation({
    riderId: req.params.id,
    actor: req.user,
    lat: req.body.lat,
    lng: req.body.lng,
    speed: req.body.speed,
    heading: req.body.heading,
  });
  return res.status(200).json(result);
}

/**
 * GET /api/riders/:id/offers
 * Exact response shape: { offers: [{ offer_id, order_id, expires_at }] }
 */
export async function getOffers(req, res) {
  const offers = await ridersService.listPendingOffers({
    riderId: req.params.id,
    actor: req.user,
  });
  return res.status(200).json({ offers });
}

/**
 * POST /api/riders/:id/offers/:offerId/accept
 */
export async function acceptOffer(req, res) {
  const result = await ridersService.acceptDispatchOffer({
    riderId: req.params.id,
    offerId: req.params.offerId,
    actor: req.user,
  });
  return res.status(200).json(result);
}
