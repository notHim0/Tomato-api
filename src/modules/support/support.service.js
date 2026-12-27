import OpenAI from 'openai';
import { query } from '../../config/db.js';
import { env } from '../../config/env.js';
import { ROLES } from '../../middleware/auth.js';
import { AppError } from '../../middleware/errorHandler.js';
import { logger } from '../../utils/logger.js';
import {
  DELAY_REASONS,
  SUPPORT_TOOL_DEFINITIONS,
  assertAuthorizedOrder,
  executeSupportTool,
} from './support.tools.js';

export { DELAY_REASONS };

const MAX_TOOL_ROUNDS = 4;
const UUID_FIND_REGEX = /[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}/i;

const SYSTEM_PROMPT = [
  'You are Tomato\'s order support assistant.',
  'You MUST call the provided tools before answering any question about an order.',
  'NEVER guess, assume, or invent an order status, rider location, ETA, or delay reason.',
  'Only state facts explicitly returned by tool calls.',
  'Answer concisely, mentioning the exact current status, live ETA (if applicable), and factual reason for any delay.',
].join(' ');

/** @type {OpenAI | null} */
let defaultClient = null;
/** @type {(() => any) | null} */
let clientFactoryOverride = null;

/**
 * Inject a custom OpenAI-compatible client factory (used by automated tests).
 * @param {(() => any) | null} factory
 */
export function setLlmClientFactory(factory) {
  clientFactoryOverride = factory;
}

/**
 * Reset any injected LLM client factory back to default environment configuration.
 */
export function resetLlmClientFactory() {
  clientFactoryOverride = null;
  defaultClient = null;
}

/**
 * Check whether a usable (non-empty, non-placeholder) LLM API key is configured.
 */
function hasUsableLlmKey() {
  if (clientFactoryOverride) return true;
  const key = (env.LLM_API_KEY || '').trim();
  if (!key) return false;
  const lower = key.toLowerCase();
  if (
    lower.startsWith('sk-placeholder') ||
    lower === 'your-api-key' ||
    lower === 'your_api_key' ||
    lower === 'changeme' ||
    lower === 'change-me' ||
    (key.startsWith('<') && key.endsWith('>'))
  ) {
    return false;
  }
  return true;
}

/**
 * Lazily construct an OpenAI-compatible client configured via
 * `LLM_BASE_URL`, `LLM_API_KEY`, and `LLM_MODEL`.
 */
export function getLlmClient() {
  if (clientFactoryOverride) {
    return clientFactoryOverride();
  }
  if (!hasUsableLlmKey()) {
    return null;
  }
  if (!defaultClient) {
    defaultClient = new OpenAI({
      apiKey: env.LLM_API_KEY,
      baseURL: env.LLM_BASE_URL,
    });
  }
  return defaultClient;
}

/**
 * Resolve the target order UUID from explicit param, question text, or customer's most recent order.
 * @param {{ orderId?: string, question: string, actor: { id: string, role: string } }} params
 * @returns {Promise<string | null>}
 */
async function resolveOrderId({ orderId, question, actor }) {
  if (orderId) {
    return orderId;
  }

  const uuidMatch = question?.match(UUID_FIND_REGEX);
  if (uuidMatch) {
    return uuidMatch[0];
  }

  if (actor.role === ROLES.CUSTOMER) {
    const { rows } = await query(
      `SELECT id FROM orders
       WHERE customer_id = $1
       ORDER BY created_at DESC
       LIMIT 1`,
      [actor.id],
    );
    if (rows.length > 0) {
      return rows[0].id;
    }
  }

  return null;
}

/**
 * Build a strictly factual fallback answer directly from grounded tool outputs.
 * @param {{ details: Record<string, any>, eta: Record<string, any>, delay: Record<string, any> }} data
 * @returns {string}
 */
function buildFallbackAnswer({ details, eta, delay }) {
  const parts = [`Your order is currently ${details.status}.`];

  if (details.status === 'DELIVERED') {
    parts.push('It has been delivered.');
  } else if (details.status === 'CANCELLED') {
    parts.push('It has been cancelled.');
  } else if (eta.eta_seconds > 0) {
    const etaMins = Math.max(1, Math.round(eta.eta_seconds / 60));
    parts.push(`Estimated arrival is about ${etaMins} minute${etaMins === 1 ? '' : 's'} (${eta.distance_km} km away).`);
  }

  if (delay.is_delayed) {
    parts.push(`Delay reason: ${delay.delay_reason}. ${delay.summary}`);
  } else if (details.status !== 'DELIVERED' && details.status !== 'CANCELLED') {
    parts.push(delay.summary);
  }

  return parts.join(' ');
}

/**
 * Record unique tool names in execution order.
 * @param {string[]} list
 * @param {string} name
 */
function recordTool(list, name) {
  if (!list.includes(name)) {
    list.push(name);
  }
}

/**
 * Execute core read-only grounding tools so structured fields (`status`, `eta_seconds`,
 * `delay_reason`, `is_delayed`) are always authoritative even if the LLM skips one.
 */
async function ensureCoreToolData(orderId, requester, toolCache, toolsUsed) {
  const ensure = async (name) => {
    if (!toolCache.has(name)) {
      const result = await executeSupportTool(name, { order_id: orderId }, requester);
      toolCache.set(name, result);
      recordTool(toolsUsed, name);
    }
    return toolCache.get(name);
  };

  const [details, eta, delay] = await Promise.all([
    ensure('get_order_details'),
    ensure('get_live_rider_eta'),
    ensure('classify_order_delay'),
  ]);

  return { details, eta, delay };
}

/**
 * Answer customer order support questions using grounded read-only DB/Redis tool calls
 * and deterministic ops delay classification. Falls back gracefully if the LLM is unconfigured
 * or unreachable, never hallucinating order state or failing with 500.
 *
 * @param {{
 *   orderId?: string,
 *   question: string,
 *   actor: { id: string, role: string },
 * }} params
 */
export async function answerSupportQuestion({ orderId, question, actor }) {
  const resolvedOrderId = await resolveOrderId({ orderId, question, actor });

  if (!resolvedOrderId) {
    return {
      answer:
        'I could not find an order linked to your request. Please share your order_id (UUID) so I can check the live status for you.',
      order_id: null,
      status: null,
      eta_seconds: null,
      delay_reason: DELAY_REASONS.ON_TIME,
      is_delayed: false,
      tools_used: [],
      used_fallback: true,
    };
  }

  // Requester identity comes strictly from Express auth, never LLM arguments.
  const requester = {
    requesterId: actor.id,
    requesterRole: actor.role,
  };

  // Enforce ownership up front before calling any external LLM provider.
  await assertAuthorizedOrder(resolvedOrderId, requester);

  const toolsUsed = [];
  const toolCache = new Map();
  let finalAnswer = null;
  let usedFallback = false;

  const client = getLlmClient();

  if (!client) {
    usedFallback = true;
  } else {
    const messages = [
      { role: 'system', content: SYSTEM_PROMPT },
      {
        role: 'user',
        content: `Order ID: ${resolvedOrderId}\nCustomer Question: ${question}`,
      },
    ];

    try {
      for (let round = 0; round < MAX_TOOL_ROUNDS; round += 1) {
        const response = await client.chat.completions.create({
          model: env.LLM_MODEL,
          messages,
          tools: SUPPORT_TOOL_DEFINITIONS,
          tool_choice: 'auto',
        });

        const assistantMessage = response?.choices?.[0]?.message;
        if (!assistantMessage) {
          break;
        }

        const toolCalls = assistantMessage.tool_calls;
        if (Array.isArray(toolCalls) && toolCalls.length > 0) {
          messages.push(assistantMessage);

          for (const call of toolCalls) {
            const toolName = call?.function?.name;
            let parsedArgs = {};
            try {
              parsedArgs = call?.function?.arguments
                ? JSON.parse(call.function.arguments)
                : {};
            } catch {
              parsedArgs = {};
            }

            const effectiveArgs = {
              ...parsedArgs,
              order_id: parsedArgs.order_id || resolvedOrderId,
            };

            const toolResult = await executeSupportTool(toolName, effectiveArgs, requester);
            toolCache.set(toolName, toolResult);
            recordTool(toolsUsed, toolName);

            messages.push({
              role: 'tool',
              tool_call_id: call.id,
              content: JSON.stringify(toolResult),
            });
          }
          continue;
        }

        if (typeof assistantMessage.content === 'string' && assistantMessage.content.trim()) {
          finalAnswer = assistantMessage.content.trim();
        }
        break;
      }
    } catch (err) {
      // Never swallow authorization/not-found errors into a fallback response.
      if (err instanceof AppError && (err.statusCode === 403 || err.statusCode === 404)) {
        throw err;
      }
      logger.warn('support', 'LLM call failed, using deterministic grounded fallback', {
        error: err.message,
      });
      usedFallback = true;
    }
  }

  const { details, eta, delay } = await ensureCoreToolData(
    resolvedOrderId,
    requester,
    toolCache,
    toolsUsed,
  );

  if (!finalAnswer) {
    finalAnswer = buildFallbackAnswer({ details, eta, delay });
    usedFallback = true;
  }

  return {
    answer: finalAnswer,
    order_id: details.id,
    status: details.status,
    eta_seconds: eta.eta_seconds,
    delay_reason: delay.delay_reason,
    is_delayed: delay.is_delayed,
    tools_used: toolsUsed,
    ...(usedFallback ? { used_fallback: true } : {}),
  };
}
