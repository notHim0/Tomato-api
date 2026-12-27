import { Router } from 'express';
import { getLiveSurgeSnapshot } from './surge.service.js';

const router = Router();

/**
 * GET /api/dispatch/surge
 * Returns live city surge multiplier and demand/supply snapshot.
 */
router.get('/surge', async (_req, res) => {
  const snapshot = await getLiveSurgeSnapshot();
  return res.status(200).json(snapshot);
});

export default router;
