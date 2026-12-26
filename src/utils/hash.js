import crypto from 'node:crypto';

/**
 * Recursively sort object keys so JSON hashing is deterministic regardless of key order.
 * @param {unknown} value
 * @returns {unknown}
 */
function canonicalize(value) {
  if (Array.isArray(value)) {
    return value.map(canonicalize);
  }
  if (value !== null && typeof value === 'object') {
    const sorted = {};
    for (const key of Object.keys(value).sort()) {
      sorted[key] = canonicalize(value[key]);
    }
    return sorted;
  }
  return value;
}

/**
 * Compute deterministic SHA-256 hex digest of a request payload for idempotency checks.
 * @param {unknown} body
 * @returns {string}
 */
export function hashRequestBody(body) {
  const normalized = JSON.stringify(canonicalize(body ?? {}));
  return crypto.createHash('sha256').update(normalized).digest('hex');
}

/**
 * Compute HMAC-SHA256 hex signature for `<timestamp>.<rawBody>`.
 * @param {string} secret
 * @param {string | number} timestamp
 * @param {Buffer | string} rawBody
 * @returns {string}
 */
export function computeWebhookHmac(secret, timestamp, rawBody) {
  const payload = Buffer.isBuffer(rawBody)
    ? Buffer.concat([Buffer.from(`${timestamp}.`, 'utf8'), rawBody])
    : Buffer.from(`${timestamp}.${rawBody}`, 'utf8');

  return crypto.createHmac('sha256', secret).update(payload).digest('hex');
}

/**
 * Parse `X-Signature: t=<unix seconds>,v1=<hex digest>`.
 * @param {string | undefined} header
 * @returns {{ timestamp: string, v1: string } | null}
 */
export function parseSignatureHeader(header) {
  if (!header || typeof header !== 'string') {
    return null;
  }

  let timestamp = '';
  let v1 = '';

  for (const part of header.split(',')) {
    const [rawKey, ...rest] = part.trim().split('=');
    const key = rawKey?.trim();
    const val = rest.join('=').trim();
    if (key === 't' && /^\d+$/.test(val)) {
      timestamp = val;
    } else if (key === 'v1' && /^[0-9a-fA-F]+$/.test(val)) {
      v1 = val.toLowerCase();
    }
  }

  if (!timestamp || !v1) {
    return null;
  }

  return { timestamp, v1 };
}

/**
 * Constant-time hex signature comparison via `crypto.timingSafeEqual`.
 * @param {string} expectedHex
 * @param {string} providedHex
 * @returns {boolean}
 */
export function timingSafeHexEqual(expectedHex, providedHex) {
  if (
    typeof expectedHex !== 'string' ||
    typeof providedHex !== 'string' ||
    expectedHex.length !== providedHex.length ||
    expectedHex.length % 2 !== 0
  ) {
    return false;
  }

  const expectedBuf = Buffer.from(expectedHex, 'hex');
  const providedBuf = Buffer.from(providedHex, 'hex');
  if (expectedBuf.length !== providedBuf.length) {
    return false;
  }

  return crypto.timingSafeEqual(expectedBuf, providedBuf);
}
