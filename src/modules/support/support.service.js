import OpenAI from 'openai';
import { env } from '../../config/env.js';
import { AppError } from '../../middleware/errorHandler.js';

/**
 * Structured delay classification enum for operations & grounded customer responses.
 * Matches architecture.md section 5.5.
 */
export const DELAY_REASONS = Object.freeze({
  ON_TIME: 'ON_TIME',
  PAYMENT_PENDING: 'PAYMENT_PENDING',
  RESTAURANT_PREP_DELAY: 'RESTAURANT_PREP_DELAY',
  DISPATCH_NO_RIDER_AVAILABLE: 'DISPATCH_NO_RIDER_AVAILABLE',
  RIDER_PICKUP_DELAY: 'RIDER_PICKUP_DELAY',
  TRANSIT_DELAY: 'TRANSIT_DELAY',
});

/** @type {OpenAI | null} */
let openaiClient = null;

/**
 * Lazily construct an OpenAI-compatible client configured via
 * `LLM_BASE_URL`, `LLM_API_KEY`, and `LLM_MODEL`.
 * @returns {OpenAI}
 */
export function getLlmClient() {
  if (!env.LLM_API_KEY) {
    throw new AppError(
      503,
      'LLM_NOT_CONFIGURED',
      'LLM_API_KEY is not configured for POST /api/support/ask',
    );
  }
  if (!openaiClient) {
    openaiClient = new OpenAI({
      apiKey: env.LLM_API_KEY,
      baseURL: env.LLM_BASE_URL,
    });
  }
  return openaiClient;
}

/**
 * Answer customer questions ("where is my order?", "why is it late?") using
 * grounded read-only DB/Redis tool calls and emit a structured `delay_reason`.
 *
 * @param {{
 *   orderId?: string,
 *   question: string,
 *   actor: { id: string, role: string },
 * }} _params
 * @returns {Promise<{ answer: string, delay_reason: string, order_id: string | null }>}
 */
export async function answerSupportQuestion(_params) {
  // TODO(M7): Implement grounded tool-calling loop with OpenAI-compatible SDK:
  // 1. Validate LLM configuration via `getLlmClient()`.
  // 2. Run chat completions with `model: env.LLM_MODEL` and `tools: SUPPORT_TOOL_DEFINITIONS`
  //    (from `support.tools.js`).
  // 3. Dispatch requested tool calls through `executeSupportTool(name, args, actor)`
  //    enforcing customer ownership (or admin role).
  // 4. Classify stage delay into one of `DELAY_REASONS` from actual `order_events` durations.
  // 5. Return `{ answer, delay_reason, order_id }`.
  throw new AppError(501, 'NOT_IMPLEMENTED', 'POST /api/support/ask is not implemented yet');
}
