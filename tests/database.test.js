import assert from 'node:assert/strict';
import { createHash, randomUUID } from 'node:crypto';
import { after, before, test } from 'node:test';
import { assertLocalDatabase } from '../scripts/local-only.js';
import { asTenant, createPool } from '../src/services/db.js';

assertLocalDatabase();

const ALPHA = '00000000-0000-4000-8000-00000000000a';
const BETA = '00000000-0000-4000-8000-00000000000b';
const api = createPool('api', { max: 2 });
const worker = createPool('worker', { max: 2 });
const admin = createPool('admin', { max: 1 });
const paymentId = randomUUID();

const insertPayment = () => worker.query(
  `insert into payments (tenant_id, id, idempotency_key, request_hash, plan_id, customer_name,
     customer_email, amount_minor, currency, received_at)
   values ($1, $2, 'test', '\\x00', 'basic', 'Test', 'test@example.test', 49900, 'INR', now())
   on conflict do nothing`,
  [ALPHA, paymentId],
);

const subscribe = (tenantId) => worker.query(
  `insert into subscriptions (tenant_id, payment_id, plan_id, customer_email, starts_at, ends_at)
   values ($1, $2, 'basic', 'test@example.test', now(), now() + interval '30 days')`,
  [tenantId, paymentId],
);

before(async () => assert.equal((await insertPayment()).rowCount, 1));

after(async () => {
  await admin.query('delete from subscriptions where payment_id = $1', [paymentId]);
  await admin.query('delete from payments where id = $1', [paymentId]);
  await Promise.all([api.end(), worker.end(), admin.end()]);
});

test('a tenant sees its own payment, and another tenant does not', async () => {
  const visible = (tenantId) => asTenant(api, tenantId, async (client) =>
    (await client.query('select 1 from payments where id = $1', [paymentId])).rowCount);
  assert.equal(await visible(ALPHA), 1);
  assert.equal(await visible(BETA), 0);
});

test('the API sees nothing without a tenant, even on a reused connection', async () => {
  for (const table of ['tenants', 'plans', 'payments']) {
    assert.equal((await api.query(`select 1 from ${table}`)).rowCount, 0, table);
  }
});

test('the API cannot change a payment', async () => {
  await assert.rejects(
    asTenant(api, ALPHA, (client) => client.query("update payments set status = 'SUCCESS' where id = $1", [paymentId])),
    { code: '42501' },
  );
});

test('an API key finds only its own tenant', async () => {
  const lookup = async (key) => (await api.query('select slug from tenant_by_api_key($1)',
    [createHash('sha256').update(key).digest()])).rows.map((row) => row.slug);
  assert.deepEqual(await lookup(process.env.SEED_ALPHA_API_KEY), ['alpha']);
  assert.deepEqual(await lookup('wrong-key'), []);
});

test('a repeated payment is stored once', async () => {
  assert.equal((await insertPayment()).rowCount, 0);
});

test('one subscription per payment, and never under another tenant', async () => {
  await assert.rejects(subscribe(BETA), { code: '23503' });
  await subscribe(ALPHA);
  await assert.rejects(subscribe(ALPHA), { code: '23505' });
});
