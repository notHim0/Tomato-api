import * as ordersService from './orders.service.js';

/**
 * POST /api/orders
 */
export async function createOrder(req, res) {
  const idempotencyKey = req.get('Idempotency-Key')?.trim() || req.validated.headers['idempotency-key'];
  const { statusCode, body } = await ordersService.createOrder({
    customerId: req.user.id,
    idempotencyKey,
    payload: req.body,
  });
  return res.status(statusCode).json(body);
}

/**
 * GET /api/orders/:id
 */
export async function getOrderById(req, res) {
  const order = await ordersService.getOrderById({
    orderId: req.params.id,
    actor: req.user,
  });
  return res.status(200).json(order);
}

/**
 * POST /api/orders/:id/status
 */
export async function updateOrderStatus(req, res) {
  const order = await ordersService.updateOrderStatus({
    orderId: req.params.id,
    nextStatus: req.body.status,
    reason: req.body.reason,
    actor: req.user,
  });
  return res.status(200).json(order);
}
