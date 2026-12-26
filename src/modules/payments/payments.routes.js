import { Router } from 'express';
import * as paymentsController from './payments.controller.js';

const router = Router();

// Public webhook endpoint authenticated via raw-body HMAC-SHA256 `X-Signature` header.
// `req.rawBody` is captured by `captureRawBody` in `src/app.js` before JSON parsing.
router.post('/webhook', paymentsController.handlePaymentWebhook);

export default router;
