import { createHash } from 'node:crypto';
import { readdir, readFile } from 'node:fs/promises';
import pg from 'pg';
import { config } from '../src/shared/config.js';
import { createPool, transaction } from '../src/services/db.js';

const directory = new URL('../db/migrations/', import.meta.url);
const pool = createPool('admin', { max: 1 });

try {
  await transaction(pool, async (client) => {
    // Two deploys starting together take turns.
    await client.query('select pg_advisory_xact_lock(727001)');

    for (const [role, options] of [['api', 'nobypassrls'], ['worker', 'bypassrls']]) {
      const { user, password } = config.postgres.users[role];
      const { rowCount } = await client.query('select 1 from pg_roles where rolname = $1', [user]);
      const verb = rowCount ? 'alter' : 'create';
      await client.query(`${verb} role ${pg.escapeIdentifier(user)} login ${options} password ${pg.escapeLiteral(password)}`);
    }

    await client.query(`create table if not exists schema_migrations (
      name text primary key, checksum text not null, applied_at timestamptz not null default now())`);
    const { rows } = await client.query('select name, checksum from schema_migrations');
    const applied = new Map(rows.map((row) => [row.name, row.checksum]));

    for (const name of (await readdir(directory)).filter((file) => file.endsWith('.sql')).sort()) {
      const sql = (await readFile(new URL(name, directory), 'utf8')).replaceAll('\r\n', '\n');
      const checksum = createHash('sha256').update(sql).digest('hex');
      if (applied.has(name)) {
        if (applied.get(name) !== checksum) throw new Error(`${name} changed after it was applied. Add a new migration instead.`);
        console.log(`${name}: already applied`);
        continue;
      }
      await client.query(sql);
      await client.query('insert into schema_migrations (name, checksum) values ($1, $2)', [name, checksum]);
      console.log(`${name}: applied`);
    }
  });
} finally {
  await pool.end();
}
