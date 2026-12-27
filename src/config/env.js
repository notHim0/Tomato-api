import 'dotenv/config';
import { z } from 'zod';

const booleanString = () =>
  z
    .string()
    .optional()
    .transform((value) => value?.trim().toLowerCase() === 'true');

const envSchema = z.object({
  NODE_ENV: z.enum(['development', 'test', 'production']).default('development'),
  PORT: z.coerce.number().int().min(1).max(65535).default(3000),
  CORS_ORIGIN: z.string().default('*'),
  LOG_LEVEL: z.enum(['debug', 'info', 'warn', 'error']).default('info'),

  // Supabase Transaction Pooler (port 6543) for runtime traffic
  DATABASE_URL: z
    .string({ error: 'DATABASE_URL is required' })
    .min(1, 'DATABASE_URL is required')
    .refine(
      (val) => val.startsWith('postgres://') || val.startsWith('postgresql://'),
      'DATABASE_URL must be a postgres:// or postgresql:// connection string',
    ),

  // Supabase Session Pooler (port 5432) — only required when running src/db/migrate.js
  DIRECT_URL: z
    .string()
    .refine(
      (val) => !val || val.startsWith('postgres://') || val.startsWith('postgresql://'),
      'DIRECT_URL must be a postgres:// or postgresql:// connection string',
    )
    .optional(),

  DB_POOL_MAX: z.coerce.number().int().min(1).max(200).default(10),

  // Redis (GEO, TTL heartbeats, BullMQ, Pub/Sub)
  REDIS_URL: z
    .string({ error: 'REDIS_URL is required' })
    .min(1, 'REDIS_URL is required')
    .refine(
      (val) => val.startsWith('redis://') || val.startsWith('rediss://'),
      'REDIS_URL must be a redis:// or rediss:// connection string',
    ),

  // Auth
  JWT_SECRET: z
    .string({ error: 'JWT_SECRET is required' })
    .min(16, 'JWT_SECRET must be at least 16 characters long'),
  JWT_EXPIRES_IN: z.string().min(1).default('24h'),

  // Payments webhook HMAC-SHA256 secret
  WEBHOOK_SECRET: z
    .string({ error: 'WEBHOOK_SECRET is required' })
    .min(1, 'WEBHOOK_SECRET is required'),

  // Automated evaluation actor seeding gate
  ENABLE_EVAL_ROUTES: booleanString(),

  // OpenAI-compatible LLM configuration (required only when POST /api/support/ask runs)
  LLM_API_KEY: z.string().optional().default(''),
  LLM_BASE_URL: z
    .string()
    .url('LLM_BASE_URL must be a valid URL')
    .optional()
    .default('https://api.openai.com/v1'),
  LLM_MODEL: z.string().min(1).optional().default('gpt-4o-mini'),

  // Dispatch & tracking parameters (canonical)
  RIDER_OFFLINE_TTL_SEC: z.coerce.number().int().min(1).max(3_600).default(60),
  OFFER_TIMEOUT_MS: z.coerce.number().int().min(100).max(600_000).default(30_000),

  // Legacy aliases retained for backward compatibility with older .env files
  DISPATCH_OFFER_TTL_SECONDS: z.coerce.number().int().min(5).max(300).default(30),
  RIDER_HEARTBEAT_TTL_SECONDS: z.coerce.number().int().min(10).max(600).default(60),
});

/**
 * Parse and validate process environment variables with fail-fast errors.
 * @param {NodeJS.ProcessEnv} [rawEnv=process.env]
 */
export function loadEnv(rawEnv = process.env) {
  const result = envSchema.safeParse(rawEnv);
  if (!result.success) {
    const formatted = result.error.issues
      .map((issue) => `  - ${issue.path.join('.') || 'ENV'}: ${issue.message}`)
      .join('\n');
    throw new Error(`Invalid environment configuration:\n${formatted}`);
  }
  return Object.freeze(result.data);
}

export const env = loadEnv();
