import { createHash } from 'node:crypto';
import { createPool, transaction } from '../src/services/db.js';
import { assertLocalDatabase } from './local-only.js';

assertLocalDatabase();

const whenSuccess = { name: 'activate on success', when: { status: 'SUCCESS' }, then: [{ job: 'subscription.activate' }] };
const whenFailed = { name: 'tell the customer it failed', when: { status: 'FAILED' }, then: [{ job: 'email.send', template: 'payment-failed' }] };
const whenPending = { name: 'tell the customer it is pending', when: { status: 'PENDING' }, then: [{ job: 'email.send', template: 'payment-pending' }] };

const tenants = [
  {
    id: '00000000-0000-4000-8000-00000000000a',
    slug: 'alpha',
    name: 'Alpha Fitness (sample)',
    apiKey: process.env.SEED_ALPHA_API_KEY,
    webhookSecret: process.env.SEED_ALPHA_WEBHOOK_SECRET,
    rateLimit: 50_000,
    plans: [['basic', 'Basic', 49_900, 'INR', 30], ['pro', 'Pro', 149_900, 'INR', 30]],
    // Waits quietly while a payment is pending.
    rules: [whenSuccess, whenFailed],
  },
  {
    id: '00000000-0000-4000-8000-00000000000b',
    slug: 'beta',
    name: 'Beta Learning (sample)',
    apiKey: process.env.SEED_BETA_API_KEY,
    webhookSecret: process.env.SEED_BETA_WEBHOOK_SECRET,
    rateLimit: 10_000,
    plans: [['annual', 'Annual', 999_900, 'INR', 365]],
    // Same outcomes, plus an email while a payment is pending: a rule change, not a code change.
    rules: [whenSuccess, whenFailed, whenPending],
  },
];

const pool = createPool('admin', { max: 1 });
try {
  await transaction(pool, async (client) => {
    for (const tenant of tenants) {
      if (!tenant.apiKey || !tenant.webhookSecret) throw new Error(`Missing SEED_* values for ${tenant.slug} in .env`);
      await client.query(
        `insert into tenants (id, slug, name, api_key_hash, webhook_secret, rate_limit_per_sec)
         values ($1, $2, $3, $4, $5, $6)
         on conflict (id) do update set name = excluded.name, api_key_hash = excluded.api_key_hash,
           webhook_secret = excluded.webhook_secret, rate_limit_per_sec = excluded.rate_limit_per_sec`,
        [tenant.id, tenant.slug, tenant.name, createHash('sha256').update(tenant.apiKey).digest(), tenant.webhookSecret, tenant.rateLimit],
      );
      await client.query('insert into invoice_counters (tenant_id) values ($1) on conflict do nothing', [tenant.id]);
      for (const plan of tenant.plans) {
        await client.query(
          `insert into plans (tenant_id, id, name, amount_minor, currency, interval_days)
           values ($1, $2, $3, $4, $5, $6) on conflict do nothing`,
          [tenant.id, ...plan],
        );
      }
      await client.query(
        'insert into rule_sets (tenant_id, version, rules, active) values ($1, 1, $2, true) on conflict do nothing',
        [tenant.id, JSON.stringify(tenant.rules)],
      );
      console.log(`Tenant ready: ${tenant.slug}`);
    }
  });
} finally {
  await pool.end();
}
