import pg from 'pg';
import { config } from '../shared/config.js';

// Without a limit, a connection that dies silently would hold a worker forever.
const TIMEOUT_MS = { api: 10_000, worker: 60_000, admin: 0 };

/** @param {'admin' | 'api' | 'worker'} role */
export function createPool(role, options = {}) {
  const { host, port, database, poolSize, users } = config.postgres;
  const pool = new pg.Pool({ host, port, database, max: poolSize, connectionTimeoutMillis: 5000, keepAlive: true, query_timeout: TIMEOUT_MS[role], ...users[role], application_name: `demo-${role}`, ...options });
  // Without a listener, an idle connection dropped by a Postgres restart would crash the process.
  pool.on('error', (error) => console.error('postgres idle connection error:', error.message));
  return pool;
}

export async function transaction(pool, work) {
  const client = await pool.connect();
  let broken;
  try {
    await client.query('begin');
    const result = await work(client);
    await client.query('commit');
    return result;
  } catch (error) {
    await client.query('rollback').catch((rollbackError) => { broken = rollbackError; });
    throw error;
  } finally {
    client.release(broken);
  }
}

/** Runs work as one tenant. The setting ends with the transaction, so pooled connections stay clean. */
export function asTenant(pool, tenantId, work) {
  return transaction(pool, async (client) => {
    await client.query("select set_config('app.tenant_id', $1, true)", [tenantId]);
    return work(client);
  });
}
