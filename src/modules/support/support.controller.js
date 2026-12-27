import * as supportService from './support.service.js';

/**
 * POST /api/support/ask
 */
export async function askSupport(req, res) {
  const result = await supportService.answerSupportQuestion({
    orderId: req.body.order_id,
    question: req.body.question ?? req.body.message,
    actor: req.user,
  });
  return res.status(200).json(result);
}
