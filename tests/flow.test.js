// End to end against the running app: npm run app
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { after, before, test } from 'node:test';
import { setTimeout as sleep } from 'node:timers/promises';
import { assertLocalDatabase } from '../scripts/local-only.js';
import { createPool } from '../src/services/db.js';
import { sign } from '../src/domain/webhook-signature.js';

assertLocalDatabase();
const API = 'http://127.0.0.1:4100';
const INBOX = `http://127.0.0.1:${process.env.MAILPIT_UI_PORT}`;
const KEYS = { alpha: process.env.SEED_ALPHA_API_KEY, beta: process.env.SEED_BETA_API_KEY };
const SECRETS = { alpha: process.env.SEED_ALPHA_WEBHOOK_SECRET, beta: process.env.SEED_BETA_WEBHOOK_SECRET };
const run = randomUUID().slice(0, 8);
const db = createPool('worker', { max: 2 });

before(async () => assert.equal((await fetch(`${API}/health`).catch(() => ({}))).status, 200, 'start the app first: npm run app'));
after(() => db.end());

async function pay({ tenant = 'alpha', outcome = 'success', key = randomUUID(), planId = tenant === 'alpha' ? 'pro' : 'annual', apiKey = KEYS[tenant], extra = {} } = {}) {
  const email = `${outcome}@${run}-${key.slice(0, 8)}.example.test`;
  const response = await fetch(`${API}/v1/payments`, {
    method: 'POST',
    headers: { 'content-type': 'application/json', 'x-api-key': apiKey, 'idempotency-key': key },
    body: JSON.stringify({ planId, customer: { name: 'Asha Rao', email }, ...extra }),
  });
  return { code: response.status, key, email, ...await response.json() };
}

const get = async (id, tenant = 'alpha') => {
  const response = await fetch(`${API}/v1/payments/${id}`, { headers: { 'x-api-key': KEYS[tenant] } });
  return { code: response.status, ...await response.json() };
};

async function until(check, what, timeoutMs = 25_000) {
  const end = Date.now() + timeoutMs;
  while (Date.now() < end) {
    const result = await check();
    if (result) return result;
    await sleep(100);
  }
  throw new Error(`Timed out waiting for ${what}`);
}

const inbox = async (email) => (await (await fetch(`${INBOX}/api/v1/search?query=${encodeURIComponent(`to:"${email}"`)}`)).json()).messages;
const invoiced = (id, tenant) => until(async () => { const p = await get(id, tenant); return p.invoiceNumber && p; }, 'an invoice');

async function webhook(tenant, event, { secret = SECRETS[tenant], timestamp = String(Math.floor(Date.now() / 1000)) } = {}) {
  const body = JSON.stringify({ eventId: randomUUID(), ...event });
  const response = await fetch(`${API}/v1/webhooks/${tenant}`, {
    method: 'POST',
    headers: { 'content-type': 'application/json', 'x-webhook-timestamp': timestamp, 'x-webhook-signature': sign(secret, timestamp, body) },
    body,
  });
  return response.status;
}

test('success: subscription, invoice and one email with a PDF', async () => {
  const payment = await pay();
  assert.equal(payment.code, 202);
  const done = await invoiced(payment.id);
  assert.equal(done.status, 'SUCCESS');
  assert.equal(done.amountMinor, 149900);
  assert.equal(done.subscription.plan, 'Pro');
  const [message] = await until(async () => { const m = await inbox(payment.email); return m.length && m; }, 'the email');
  assert.equal(message.Attachments, 1);
  const response = await fetch(`${API}/v1/payments/${payment.id}/invoice`, { headers: { 'x-api-key': KEYS.alpha } });
  assert.equal(response.headers.get('content-type'), 'application/pdf');
  assert.equal(Buffer.from(await response.arrayBuffer()).subarray(0, 5).toString(), '%PDF-');
});

test('failure: marked failed, customer told, no subscription or invoice', async () => {
  const payment = await pay({ outcome: 'fail' });
  const failed = await until(async () => { const p = await get(payment.id); return p.status === 'FAILED' && p; }, 'FAILED');
  assert.equal(failed.failureReason, 'Card declined by the bank');
  assert.equal(failed.subscription, null);
  assert.equal(failed.invoiceNumber, null);
  const [message] = await until(async () => { const m = await inbox(payment.email); return m.length && m; }, 'the email');
  assert.match(message.Subject, /did not go through/);
  assert.equal(message.Attachments, 0);
});

test('pending: waits, then the webhook completes it', async () => {
  const payment = await pay({ tenant: 'beta', outcome: 'pending' });
  const waiting = await until(async () => { const p = await get(payment.id, 'beta'); return p.status === 'PENDING' && p; }, 'PENDING');
  assert.equal(waiting.subscription, null);
  assert.equal((await invoiced(payment.id, 'beta')).status, 'SUCCESS');
  // Beta's rules also send an email while the payment is pending.
  const messages = await until(async () => { const m = await inbox(payment.email); return m.length === 2 && m; }, 'both emails');
  assert.ok(messages.some((message) => /being confirmed/.test(message.Subject)));
});

test('pending without a webhook: the recheck completes it', async () => {
  const payment = await pay({ outcome: 'silent' });
  assert.equal((await invoiced(payment.id)).status, 'SUCCESS');
});

test('repeats: twenty identical requests make one payment, one invoice and one email', async () => {
  const key = randomUUID();
  const responses = await Promise.all(Array.from({ length: 20 }, () => pay({ key })));
  assert.deepEqual([...new Set(responses.map((r) => `${r.code} ${r.id}`))], [`202 ${responses[0].id}`]);
  await invoiced(responses[0].id);
  await until(async () => (await inbox(responses[0].email)).length > 0, 'the email');
  await sleep(1000);
  assert.equal((await inbox(responses[0].email)).length, 1);
});

test('a reused key with different details keeps the first request and is flagged', async () => {
  const first = await pay();
  await invoiced(first.id);
  assert.equal((await pay({ key: first.key, planId: 'basic' })).id, first.id);
  await until(async () => (await db.query("select 1 from payment_reviews where payment_id = $1 and reason = 'idempotency key reused'", [first.id])).rowCount, 'the review');
  assert.equal((await get(first.id)).amountMinor, 149900);
});

test('late webhooks: ignored after success, reviewed after failure', async () => {
  const [paid, failed] = [await pay(), await pay({ outcome: 'fail' })];
  await invoiced(paid.id);
  await until(async () => (await get(failed.id)).status === 'FAILED', 'FAILED');
  assert.equal(await webhook('alpha', { paymentId: paid.id, status: 'FAILED' }), 200);
  assert.equal(await webhook('alpha', { paymentId: failed.id, status: 'SUCCESS' }), 200);
  await until(async () => (await db.query("select 1 from payment_reviews where payment_id = $1 and reason = 'success after failure'", [failed.id])).rowCount, 'the review');
  assert.equal((await get(paid.id)).status, 'SUCCESS');
  assert.equal((await get(failed.id)).status, 'FAILED');
});

test('webhooks: wrong secret, wrong tenant, old timestamp and bad events are refused', async () => {
  const event = { paymentId: randomUUID(), status: 'SUCCESS' };
  assert.equal(await webhook('alpha', event, { secret: 'wrong' }), 401);
  assert.equal(await webhook('beta', event, { secret: SECRETS.alpha }), 401);
  assert.equal(await webhook('nobody', event, { secret: 'x' }), 401);
  assert.equal(await webhook('alpha', event, { timestamp: '1700000000' }), 401);
  assert.equal(await webhook('alpha', { paymentId: randomUUID(), status: 'REFUNDED' }), 400);
});

test('one tenant cannot read or change the payment of another', async () => {
  const payment = await pay({ outcome: 'fail' });
  await until(async () => (await get(payment.id)).status === 'FAILED', 'FAILED');
  assert.equal((await get(payment.id, 'beta')).code, 404);
  assert.equal(await webhook('beta', { paymentId: payment.id, status: 'SUCCESS' }), 200);
  await sleep(1500);
  assert.equal((await get(payment.id)).status, 'FAILED');
  assert.equal((await db.query('select 1 from payment_reviews where payment_id = $1', [payment.id])).rowCount, 0);
});

test('bad requests are refused with a clear reason', async () => {
  assert.equal((await pay({ apiKey: 'wrong' })).code, 401);
  assert.match((await pay({ planId: 'gold' })).error, /Unknown plan/);
  assert.equal((await pay({ extra: { amountMinor: 1 } })).code, 400);
  assert.equal((await pay({ key: 'has space' })).code, 400);
  assert.equal((await get('not-a-uuid')).code, 400);
});
