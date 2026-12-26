import { z } from 'zod';

export const riderIdParamSchema = z.object({
  id: z.string().uuid('Rider id must be a valid UUID'),
});

export const riderOfferParamSchema = z.object({
  id: z.string().uuid('Rider id must be a valid UUID'),
  offerId: z.string().uuid('Offer id must be a valid UUID'),
});

export const riderLocationBodySchema = z.object({
  lat: z.number().min(-90).max(90),
  lng: z.number().min(-180).max(180),
});
