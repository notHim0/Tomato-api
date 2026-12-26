import * as paymentsService from './payments.service.js';

/**
 * POST /api/payments/webhook
 * Header: X-Signature: t=<unix seconds>,v1=<hex HMAC-SHA256(secret, "<t>.<raw body>")>
 * Body:   { id, type: "payment.succeeded", data: { order_id, amount } }
 */
export async function handlePaymentWebhook(req, res) {
  const signatureHeader = req.get('X-Signature');
  const result = await paymentsService.processPaymentWebhook({
    rawBody: req.rawBody,
    signatureHeader,
    event: req.body,
  });
  return res.status(200).json(result);
}
