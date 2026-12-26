import pg from 'pg';
import { env } from './env.js';

const { Pool } = pg;

const LOCAL_HOSTS = new Set(['localhost', '127.0.0.1', '::1', '[::1]']);

/**
 * Determine pg SSL config from a connection string.
 * Enables SSL with rejectUnauthorized: false for non-local hosts (e.g. Supabase).
 * @param {string} connectionString
 * @returns {false | { rejectUnauthorized: false }}
 */
export function getSslConfig(connectionString) {
  try {
    const { hostname } = new URL(connectionString);
    if (LOCAL_HOSTS.has(hostname.toLowerCase())) {
      return false;
    }
    return { rejectUnauthorized: false };
  } catch {
    return { rejectUnauthorized: false };
  }
}

/**
 * PostgreSQL pool targeting Supabase Transaction Pooler (port 6543).
 *
 * IMPORTANT: Because transaction pooling swaps underlying server connections
 * between transactions:
 *  - NEVER pass `name` (named prepared statements) to `query()`.
 *  - NEVER execute session-level `SET` statements.
 *  - NEVER use PostgreSQL `LISTEN` / `NOTIFY` (use Redis Pub/Sub instead).
 */
export const pool = new Pool({
  connectionString: env.DATABASE_URL,
  ssl: getSslConfig(env.DATABASE_URL),
  max: env.DB_POOL_MAX,
  idleTimeoutMillis: 30_000,
  connectionTimeoutMillis: 5_000,
});

pool.on('error', (err) => {
  console.error('[db] Unexpected idle client error:', err.message);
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
    await client.query('BEGIN');
    const result = await callback(client);
    await client.query('COMMIT');
    return result;
  } catch (err) {
    try {
      await client.query('ROLLBACK');
    } catch (rollbackErr) {
      console.error('[db] Transaction rollback failed:', rollbackErr.message);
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
  try {
    await pool.query('SELECT 1');
    return { ok: true, latencyMs: Date.now() - start };
  } catch (err) {
    return { ok: false, latencyMs: Date.now() - start, error: err.message };
  }
}

/**
 * Drain and close the PostgreSQL pool during graceful shutdown.
 */
export async function closeDb() {
  await pool.end();
}
