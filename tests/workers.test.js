// The database work of each worker, in a throwaway database that the running app never sees.
import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { after, before, test } from 'node:test';
import { promisify } from 'node:util';
import pg from 'pg';

const database = `demo_test_${randomUUID().slice(0, 8)}`;
const adminOptions = {
  host: process.env.POSTGRES_HOST, port: process.env.POSTGRES_PORT,
  user: process.env.POSTGRES_ADMIN_USER, password: process.env.POSTGRES_ADMIN_PASSWORD,
};
const mainDatabase = process.env.POSTGRES_DB;
process.env.POSTGRES_DB = database; // Before the modules below read it.
const { assertLocalDatabase } = await import('../scripts/local-only.js');
const { createPool } = await import('../src/services/db.js');
const { storePayments } = await import('../src/roles/intake.js');
const { applyEvents, createRuleCache } = await import('../src/roles/rules.js');
const { activate } = await import('../src/roles/subscriptions.js');
const { CLAIM_SECONDS, claimEmails, markSent, releaseEmail } = await import('../src/services/email-claims.js');
const { createInvoices } = await import('../src/roles/invoices.js');
assertLocalDatabase();

let pool;
let admin;
const SUCCESS_RULES = [{ when: { status: 'SUCCESS' }, then: [{ job: 'subscription.activate' }] }];

async function onServer(sql) {
  const client = new pg.Client({ ...adminOptions, database: mainDatabase });
  await client.connect();
  await client.query(sql).finally(() => client.end());
}

before(async () => {
  await onServer(`create database ${database}`);
  await promisify(execFile)(process.execPath, ['scripts/migrate.js'], { env: process.env });
  admin = createPool('admin', { max: 1 });
  pool = createPool('worker', { max: 8 });
});
after(async () => {
  await Promise.all([pool?.end(), admin?.end()]);
  await onServer(`drop database if exists ${database} with (force)`);
});

async function tenant({ rules = SUCCESS_RULES, counter = true, plan = true } = {}) {
  const id = randomUUID();
  await admin.query("insert into tenants (id, slug, name, api_key_hash, webhook_secret, rate_limit_per_sec) values ($1, $2, 'T', $3, 's', 1)", [id, id, Buffer.from(id)]);
  if (plan) await admin.query("insert into plans values ($1, 'pro', 'Pro', 100, 'INR', 30)", [id]);
  if (counter) await admin.query('insert into invoice_counters (tenant_id) values ($1)', [id]);
  if (rules) await admin.query('insert into rule_sets (tenant_id, version, rules, active) values ($1, 1, $2, true)', [id, JSON.stringify(rules)]);
  return id;
}
const message = (tenantId, extra = {}) => ({
  paymentId: randomUUID(), tenantId, tenantSlug: 't', idempotencyKey: randomUUID(), requestHash: 'a'.repeat(64), planId: 'pro',
  name: 'Asha', email: 'a@example.test', amountMinor: 100, currency: 'INR', receivedAt: new Date().toISOString(), ...extra,
});
const event = ({ tenantId, paymentId }, status = 'SUCCESS') => ({ tenantId, paymentId, status, source: 'charge' });
const jobs = async (job) => (await admin.query('select items from outbox where job = $1', [job])).rows.flatMap((row) => row.items);
const reviews = async (paymentId) => (await admin.query('select reason from payment_reviews where payment_id = $1', [paymentId])).rows.map((row) => row.reason);
const status = async (paymentId) => (await admin.query('select status from payments where id = $1', [paymentId])).rows[0]?.status;

test('a batch that is processed twice stores each payment and queues each charge once', async () => {
  const id = await tenant();
  const batch = Array.from({ length: 5 }, () => message(id));
  await storePayments(pool, [...batch, batch[0]]);
  await storePayments(pool, batch);
  assert.equal((await jobs('payment.charge')).filter((job) => job.tenantId === id).length, 5);
});

test('two different requests with one key in the same batch: one is kept, and it is reviewed', async () => {
  const first = message(await tenant());
  await storePayments(pool, [first, { ...first, requestHash: 'b'.repeat(64) }]);
  assert.deepEqual(await reviews(first.paymentId), ['idempotency key reused']);
});

test('events: repeated and mixed ones queue one job, and unknown payments are rejected', async () => {
  const paid = message(await tenant());
  await storePayments(pool, [paid]);
  const events = [event(paid, 'PENDING'), event(paid), event(paid), event({ ...paid, paymentId: randomUUID() })];
  const rejected = await applyEvents(pool, createRuleCache(pool), events);
  await applyEvents(pool, createRuleCache(pool), events);
  assert.deepEqual(rejected.map(({ error }) => error.message), ['unknown payment']);
  assert.equal(await status(paid.paymentId), 'SUCCESS');
  assert.equal((await jobs('subscription.activate')).filter((job) => job.paymentId === paid.paymentId).length, 1);
  assert.equal((await admin.query('select 1 from pending_checks where payment_id = $1', [paid.paymentId])).rowCount, 0);
});

test('a tenant with broken or no rules keeps its status, is reviewed, and does not stop others', async () => {
  const [broken, none, good] = [message(await tenant({ rules: [{ when: { nonsense: 1 }, then: [] }] })), message(await tenant({ rules: null })), message(await tenant())];
  await storePayments(pool, [broken, none, good]);
  assert.deepEqual(await applyEvents(pool, createRuleCache(pool), [broken, none, good].map((m) => event(m))), []);
  for (const payment of [broken, none, good]) assert.equal(await status(payment.paymentId), 'SUCCESS');
  assert.deepEqual(await reviews(broken.paymentId), ['tenant has no valid rules']);
  assert.deepEqual(await reviews(none.paymentId), ['tenant has no valid rules']);
  assert.equal((await jobs('subscription.activate')).filter((job) => job.paymentId === good.paymentId).length, 1);
});

test('a paid customer is never skipped in silence: a missing plan is a failed job', async () => {
  const [noPlan, good] = [message(await tenant({ plan: false })), message(await tenant())];
  await storePayments(pool, [noPlan, good]);
  await applyEvents(pool, createRuleCache(pool), [event(noPlan), event(good)]);
  const failures = await activate(pool, [noPlan, good]);
  assert.deepEqual(failures.map(({ item }) => item.paymentId), [noPlan.paymentId]);
  assert.match(failures[0].error.message, /no row in subscriptions/);
});

test('invoice numbers: no gaps or repeats with eight workers, and a missing counter is created', async () => {
  const id = await tenant({ counter: false });
  const batch = Array.from({ length: 400 }, () => message(id));
  await storePayments(pool, batch);
  await applyEvents(pool, createRuleCache(pool), batch.map((m) => event(m)));
  assert.deepEqual(await activate(pool, batch), []);
  // Every payment is sent twice, in overlapping groups, all at once.
  const groups = Array.from({ length: 16 }, (_, i) => batch.filter((_, n) => n % 8 === i % 8));
  assert.deepEqual((await Promise.all(groups.map((group) => createInvoices(pool, group)))).flat(), []);
  const { rows } = await admin.query('select invoice_no::int as no from invoices where tenant_id = $1 order by 1', [id]);
  assert.deepEqual(rows.map((row) => row.no), Array.from({ length: 400 }, (_, i) => i + 1));
  assert.equal((await jobs('email.send')).filter((job) => job.tenantId === id).length, 400);
});

test('email claims: one worker gets each email, and only an old claim can be taken over', async () => {
  const paid = message(await tenant());
  await storePayments(pool, [paid]);
  const email = { tenant_id: paid.tenantId, payment_id: paid.paymentId, template: 'invoice' };
  const claims = (await Promise.all(Array.from({ length: 8 }, () => claimEmails(pool, [email, email])))).flat();
  assert.equal(claims.filter((state) => state === 'new').length, 1);
  assert.equal(claims.filter((state) => state === 'taken').length, 15);

  const grow = () => admin.query('update emails_sent set claimed_at = claimed_at - make_interval(secs => $1) where payment_id = $2', [CLAIM_SECONDS + 1, paid.paymentId]);
  await grow();
  const later = (await Promise.all(Array.from({ length: 8 }, () => claimEmails(pool, [email])))).flat();
  assert.deepEqual(later.sort(), [...Array(7).fill('taken'), 'unknown']);

  await releaseEmail(pool, email);
  assert.deepEqual(await claimEmails(pool, [email]), ['new']);
  await markSent(pool, [email]);
  await grow();
  assert.deepEqual(await claimEmails(pool, [email]), ['taken'], 'a sent email is never claimed again');
});
