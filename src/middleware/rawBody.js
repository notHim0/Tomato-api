const WEBHOOK_PATH = '/api/payments/webhook';

/**
 * `verify` callback for `express.json({ verify })`.
 * Captures the exact raw request Buffer on `POST /api/payments/webhook` so
 * HMAC-SHA256 verification runs against the untouched signed bytes.
 *
 * @param {import('express').Request} req
 * @param {import('express').Response} _res
 * @param {Buffer} buf
 */
export function captureRawBody(req, _res, buf) {
  const pathname = (req.originalUrl || req.url || '').split('?')[0];
  if (pathname === WEBHOOK_PATH && buf?.length) {
    req.rawBody = Buffer.from(buf);
  } else if (pathname === WEBHOOK_PATH) {
    req.rawBody = Buffer.alloc(0);
  }
}
