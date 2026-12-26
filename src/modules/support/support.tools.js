import { AppError } from '../../middleware/errorHandler.js';

/**
 * OpenAI-compatible function tool definitions exposed to the support LLM.
 * All tools are strictly read-only and scoped to the authenticated actor.
 */
export const SUPPORT_TOOL_DEFINITIONS = Object.freeze([
  {
    type: 'function',
    function: {
      name: 'get_order_details',
      description:
        'Fetch authoritative order status, payment status, timestamps, total, and assigned rider metadata from PostgreSQL.',
      parameters: {
        type: 'object',
        properties: {
          order_id: { type: 'string', description: 'UUID of the order to inspect' },
        },
        required: ['order_id'],
      },
    },
  },
  {
    type: 'function',
    function: {
      name: 'get_order_timeline',
      description:
        'Fetch the chronological audit trail of order status transitions and dispatch events from order_events.',
      parameters: {
        type: 'object',
        properties: {
          order_id: { type: 'string', description: 'UUID of the order to inspect' },
        },
        required: ['order_id'],
      },
    },
  },
  {
    type: 'function',
    function: {
      name: 'get_live_rider_eta',
      description:
        'Fetch the assigned rider heartbeat coordinates from Redis and compute live Haversine ETA to destination.',
      parameters: {
        type: 'object',
        properties: {
          order_id: { type: 'string', description: 'UUID of the order to inspect' },
        },
        required: ['order_id'],
      },
    },
  },
]);

/**
 * Read-only tool dispatcher called by the support service during LLM tool calls.
 *
 * @param {string} toolName
 * @param {Record<string, any>} _args
 * @param {{ id: string, role: string }} _actor
 */
export async function executeSupportTool(toolName, _args, _actor) {
  // TODO(M7): Implement strict read-only handlers enforcing customer ownership / admin access:
  // - `get_order_details`: SELECT from `orders` (+ restaurant & rider summary).
  // - `get_order_timeline`: SELECT from `order_events` ordered by `created_at ASC`.
  // - `get_live_rider_eta`: GET `rider:heartbeat:<riderId>` from Redis + `estimateEtaSeconds`.
  throw new AppError(501, 'NOT_IMPLEMENTED', `Support tool '${toolName}' is not implemented yet`);
}
