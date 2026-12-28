// Usage: npm run rules -- <tenant> <rules.json>
import { readFile } from 'node:fs/promises';
import { createPool, transaction } from '../src/services/db.js';
import { compileRules } from '../src/domain/rules.js';

const [slug, file] = process.argv.slice(2);
if (!slug || !file) throw new Error('Usage: npm run rules -- <tenant> <rules.json>');
const rules = JSON.parse(await readFile(file, 'utf8'));
compileRules(rules); // Throws, naming the broken rule, before anything is saved.

const pool = createPool('admin', { max: 1 });
try {
  const version = await transaction(pool, async (client) => {
    const { rows: [tenant] } = await client.query('select id from tenants where slug = $1 for update', [slug]);
    if (!tenant) throw new Error(`Unknown tenant "${slug}"`);
    await client.query('update rule_sets set active = false where tenant_id = $1 and active', [tenant.id]);
    const { rows: [row] } = await client.query(
      `insert into rule_sets (tenant_id, version, rules, active)
       select $1, coalesce(max(version), 0) + 1, $2, true from rule_sets where tenant_id = $1 returning version`,
      [tenant.id, JSON.stringify(rules)],
    );
    return row.version;
  });
  console.log(`${slug} now uses rules version ${version}. Workers pick it up within 5 seconds.`);
} finally {
  await pool.end();
}
