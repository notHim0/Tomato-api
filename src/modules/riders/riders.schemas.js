import { z } from 'zod';

export const riderIdParamSchema = z.object({
  id: z.string().uuid('Rider id must be a valid UUID'),
});

export const riderOfferParamSchema = z.object({
  id: z.string().uuid('Rider id must be a valid UUID'),
  offerId: z.string().uuid('Offer id must be a valid UUID'),
});

// Redis GEO uses Web Mercator (EPSG:3857) and rejects latitudes beyond ±85.05112878.
export const REDIS_GEO_MAX_LAT = 85.05112878;

export const riderLocationBodySchema = z.object({
  lat: z
    .number()
    .finite()
    .min(-REDIS_GEO_MAX_LAT, `lat must be between -${REDIS_GEO_MAX_LAT} and ${REDIS_GEO_MAX_LAT}`)
    .max(REDIS_GEO_MAX_LAT, `lat must be between -${REDIS_GEO_MAX_LAT} and ${REDIS_GEO_MAX_LAT}`),
  lng: z.number().finite().min(-180).max(180),
  speed: z.number().finite().nonnegative().optional(),
  heading: z.number().finite().optional(),
});
