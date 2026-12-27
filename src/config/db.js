import pg from "pg";
import { env } from "./env.js";
import { getSslConfig } from "../utils/ssl.js";
import { logger } from "../utils/logger.js";

const { Pool } = pg;

export { getSslConfig };

/**
 * PostgreSQL pool targeting Supabase Transaction Pooler (port 6543).
 *
 * IMPORTANT: Because transaction pooling swaps underlying server connections
 * between transactions:
 *  - NEVER pass `name` (named prepared statements) to `query()`.
 *  - NEVER execute session-level `SET` statements.
 *  - NEVER use PostgreSQL `LISTEN` / `NOTIFY` (use Redis Pub/Sub instead).
 */
// Cap pool size at <= 10 to fit Render Free (512 MB RAM) and Supabase Nano pooler limits.
const MAX_POOL_SIZE = 10;
const HEALTH_CHECK_TIMEOUT_MS = 2_500;

export const pool = new Pool({
  connectionString: env.DATABASE_URL,
  ssl: getSslConfig(env.DATABASE_URL),
  max: Math.min(env.DB_POOL_MAX, MAX_POOL_SIZE),
  idleTimeoutMillis: 30_000,
  connectionTimeoutMillis: 3_000,
  // Client-side timeout (safe with transaction pooler; does not issue session SET).
  query_timeout: 10_000,
});

pool.on("error", (err) => {
  logger.error("db", "Unexpected idle client error", { error: err.message });
});

/**
 * Run a parameterized SQL query against the pool.
 * @param {string} text
 * @param {unknown[]} [params]
 */
export function query(text, params) {
  return pool.query({ text, values: params });
}

/**
 * Execute a callback inside an ACID PostgreSQL transaction (BEGIN ... COMMIT / ROLLBACK).
 * Use this for multi-step operations with row-level locks (`SELECT ... FOR UPDATE`).
 * @template T
 * @param {(client: import('pg').PoolClient) => Promise<T>} callback
 * @returns {Promise<T>}
 */
export async function withTransaction(callback) {
  const client = await pool.connect();
  try {
    await client.query("BEGIN");
    const result = await callback(client);
    await client.query("COMMIT");
    return result;
  } catch (err) {
    try {
      await client.query("ROLLBACK");
    } catch (rollbackErr) {
      logger.error("db", "Transaction rollback failed", {
        error: rollbackErr.message,
      });
    }
    throw err;
  } finally {
    client.release();
  }
}

/**
 * Lightweight connectivity check used by GET /health.
 * @returns {Promise<{ ok: boolean, latencyMs: number, error?: string }>}
 */
export async function checkDbHealth() {
  const start = Date.now();
  let timer;
  try {
    await Promise.race([
      pool.query("SELECT 1"),
      new Promise((_, reject) => {
        timer = setTimeout(
          () => reject(new Error("PostgreSQL health check timed out")),
          HEALTH_CHECK_TIMEOUT_MS,
        );
        timer.unref?.();
      }),
    ]);
    return { ok: true, latencyMs: Date.now() - start };
  } catch (err) {
    return { ok: false, latencyMs: Date.now() - start, error: err.message };
  } finally {
    clearTimeout(timer);
  }
}

/**
 * Drain and close the PostgreSQL pool during graceful shutdown.
 */
export async function closeDb() {
  await pool.end();
}
