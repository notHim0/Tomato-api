const LOCAL_HOSTS = new Set(['localhost', '127.0.0.1', '::1', '[::1]']);

/**
 * Determine PostgreSQL SSL config from a connection string.
 * Disables SSL for local development hosts and enables SSL with
 * `rejectUnauthorized: false` for managed cloud hosts (e.g. Supabase).
 *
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
