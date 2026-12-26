import 'dotenv/config';
import { readFile } from 'node:fs/promises';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import pg from 'pg';

const { Client } = pg;

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);
const LOCAL_HOSTS = new Set(['localhost', '127.0.0.1', '::1', '[::1]']);

function getSslConfig(connectionString) {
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

async function runMigration() {
  const connectionString = process.env.DIRECT_URL;
  if (!connectionString) {
    throw new Error(
      'DIRECT_URL is required to run migrations (use Supabase Session Pooler port 5432).',
    );
  }

  const schemaPath = path.join(__dirname, 'schema.sql');
  const sql = await readFile(schemaPath, 'utf8');

  const client = new Client({
    connectionString,
    ssl: getSslConfig(connectionString),
  });

  try {
    await client.connect();
    console.log('[migrate] Connected via DIRECT_URL. Applying schema.sql...');
    await client.query('BEGIN');
    await client.query(sql);
    await client.query('COMMIT');
    console.log('[migrate] Schema applied successfully.');
  } catch (err) {
    try {
      await client.query('ROLLBACK');
    } catch {
      // Ignore rollback error if connection was already broken.
    }
    throw err;
  } finally {
    await client.end();
  }
}

runMigration().catch((err) => {
  console.error('[migrate] Migration failed:', err.message);
  process.exitCode = 1;
});
