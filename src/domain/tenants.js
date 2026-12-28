import { asTenant } from '../services/db.js';
import { transient } from '../shared/errors.js';
import { sha256 } from './ids.js';
import { log } from '../shared/log.js';

const FRESH_MS = 30_000;
const STALE_MS = 5 * 60_000;
const UNKNOWN_FRESH_MS = 5_000;
const MAX_UNKNOWN = 10_000;
const MAX_LOADING = 1_000;

/**
 * Cached lookups, so a payment request never waits for Postgres. If Postgres is down, known
 * tenants keep working from the last value. Unknown keys are remembered apart, so guessing keys
 * can neither fill the memory nor push a real tenant out.
 */
export function cached(load) {
  const known = new Map();
  const unknown = new Map();
  const loading = new Map();
  return async (key) => {
    const now = Date.now();
    const entry = known.get(key);
    if (entry && now < entry.expires) return entry.value;
    if (unknown.get(key) > now) return null;

    let pending = loading.get(key);
    if (!pending) {
      // Only for new keys: a flood of guessed ones must not stop a real tenant from refreshing.
      if (!entry && loading.size >= MAX_LOADING) throw transient('Too many tenant lookups at once');
      pending = load(key).then((value) => {
        if (value) {
          known.set(key, { value, expires: Date.now() + FRESH_MS });
          unknown.delete(key);
        } else {
          known.delete(key);
          if (unknown.size >= MAX_UNKNOWN) unknown.clear();
          unknown.set(key, Date.now() + UNKNOWN_FRESH_MS);
        }
        return value;
      }, (error) => {
        if (!entry) throw error;
        log.warn({ error: error.message }, 'tenant refresh failed, using the last value');
        entry.expires = Date.now() + 1000;
        return entry.value;
      }).finally(() => loading.delete(key));
      pending.catch(() => {});
      loading.set(key, pending);
    }
    // A value that expired a moment ago is served while it refreshes. An old one is not.
    return entry && now - entry.expires < STALE_MS ? entry.value : pending;
  };
}

export function createTenantLookup(pool) {
  const byKeyHash = cached(async (keyHash) => {
    const { rows: [tenant] } = await pool.query('select * from tenant_by_api_key($1)', [Buffer.from(keyHash, 'hex')]);
    if (!tenant) return null;
    const { rows } = await asTenant(pool, tenant.id, (client) => client.query('select id, amount_minor, currency from plans'));
    return {
      id: tenant.id,
      slug: tenant.slug,
      ratePerSecond: tenant.rate_limit_per_sec,
      plans: new Map(rows.map((plan) => [plan.id, { amountMinor: Number(plan.amount_minor), currency: plan.currency }])),
    };
  });
  return {
    byApiKey: (apiKey) => byKeyHash(sha256(apiKey).toString('hex')),
    forWebhook: cached(async (slug) => {
      const { rows: [tenant] } = await pool.query('select * from webhook_tenant($1)', [slug]);
      return tenant ? { id: tenant.id, secret: tenant.webhook_secret } : null;
    }),
  };
}

/** Token bucket per tenant. The limit is shared evenly between the API processes. */
export function createRateLimiter(processes) {
  const buckets = new Map();
  return ({ id, ratePerSecond }, now = performance.now()) => {
    const rate = Math.max(1, ratePerSecond / processes);
    let bucket = buckets.get(id);
    if (!bucket) buckets.set(id, bucket = { tokens: rate, at: now });
    bucket.tokens = Math.min(rate, bucket.tokens + ((now - bucket.at) / 1000) * rate);
    bucket.at = now;
    if (bucket.tokens < 1) return false;
    bucket.tokens -= 1;
    return true;
  };
}
