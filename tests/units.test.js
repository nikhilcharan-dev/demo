import assert from 'node:assert/strict';
import { test } from 'node:test';
import { setTimeout as sleep } from 'node:timers/promises';
import { Batcher, chunk, mergeBatches } from '../src/batching.js';
import { isBadData, isTransient, isolateBadData } from '../src/errors.js';
import { paymentIdFor } from '../src/ids.js';
import { formatMoney } from '../src/money.js';
import { nextStop } from '../src/rabbit.js';
import { compileRules, transition } from '../src/rules.js';
import { isPaymentRequested } from '../src/schemas.js';
import { cached, createRateLimiter } from '../src/tenants.js';
import { sign, verify } from '../src/webhook-signature.js';

const facts = { status: 'SUCCESS', source: 'charge', planId: 'pro', amountMinor: 149900, currency: 'INR' };

test('rules: every matching rule adds its jobs once', () => {
  const evaluate = compileRules([
    { when: { status: 'SUCCESS' }, then: [{ job: 'subscription.activate' }] },
    { when: { status: { in: ['SUCCESS', 'PENDING'] }, amountMinor: { gte: 100000, lt: 200000 } }, then: [{ job: 'subscription.activate' }, { job: 'email.send', template: 'payment-pending' }] },
    { when: { status: 'FAILED' }, then: [{ job: 'email.send', template: 'payment-failed' }] },
  ]);
  assert.deepEqual(evaluate(facts), [{ job: 'subscription.activate' }, { job: 'email.send', template: 'payment-pending' }]);
  assert.deepEqual(evaluate({ ...facts, status: 'PENDING', amountMinor: 1 }), []);
});

test('rules: anything outside the fixed lists is refused', () => {
  const then = [{ job: 'subscription.activate' }];
  for (const [rule, message] of [
    [{ when: { password: 'x' }, then }, /unknown fact/],
    [{ when: { status: { constructor: 'x' } }, then }, /unknown operator/],
    [{ when: { status: {} }, then }, /no condition/],
    [{ when: {}, then }, /empty/],
    [{ when: { status: 'SUCCESS' }, then: [{ job: 'toString' }] }, /unknown job/],
    [{ when: { status: 'SUCCESS' }, then: [{ job: 'email.send', template: '../secret' }] }, /unknown email template/],
  ]) assert.throws(() => compileRules([rule]), message);
});

test('transitions: success is final, and a late success after a failure is reviewed', () => {
  const table = {
    RECEIVED: { PENDING: 'apply', SUCCESS: 'apply', FAILED: 'apply' },
    PENDING: { PENDING: 'ignore', SUCCESS: 'apply', FAILED: 'apply' },
    SUCCESS: { PENDING: 'ignore', SUCCESS: 'ignore', FAILED: 'ignore' },
    FAILED: { PENDING: 'ignore', SUCCESS: 'review', FAILED: 'ignore' },
  };
  for (const [from, row] of Object.entries(table)) for (const [to, expected] of Object.entries(row)) assert.equal(transition(from, to), expected, `${from} to ${to}`);
});

test('payment IDs: stable per tenant and key, and valid UUIDs', () => {
  const id = paymentIdFor('tenant-a', 'order-1');
  assert.equal(id, paymentIdFor('tenant-a', 'order-1'));
  assert.notEqual(id, paymentIdFor('tenant-b', 'order-1'));
  assert.match(id, /^[0-9a-f]{8}-[0-9a-f]{4}-8[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/);
});

test('webhook signatures: tampered, replayed and malformed ones fail', () => {
  const now = 1_800_000_000_000;
  const timestamp = String(now / 1000);
  const body = Buffer.from('{"status":"SUCCESS"}');
  const signature = sign('secret', timestamp, body);
  assert.equal(verify('secret', { timestamp, signature }, body, now), true);
  assert.equal(verify('secret', { timestamp, signature }, Buffer.from('{"status":"FAILED"}'), now), false);
  assert.equal(verify('other', { timestamp, signature }, body, now), false);
  assert.equal(verify('secret', { timestamp, signature }, body, now + 301_000), false);
  assert.equal(verify('secret', { timestamp, signature: 'zz' }, body, now), false);
  assert.equal(verify('secret', {}, body, now), false);
});

test('rate limit: a burst up to the limit, then the steady rate, per tenant', () => {
  const allow = createRateLimiter(2);
  const tenant = { id: 'a', ratePerSecond: 20 };
  const passed = (at) => Array.from({ length: 50 }, () => allow(tenant, at)).filter(Boolean).length;
  assert.equal(passed(0), 10);
  assert.equal(passed(500), 5);
  assert.equal(allow({ id: 'b', ratePerSecond: 20 }, 500), true);
});

test('failed jobs wait longer each time, then go to the dead queue', () => {
  let item = { paymentId: 'p' };
  const path = [];
  for (let i = 0; i < 4; i++) {
    const stop = nextStop(item, new Error('boom'));
    path.push(stop.exchange);
    item = stop.item;
  }
  assert.deepEqual(path, ['jobs.retry.5000', 'jobs.retry.30000', 'jobs.retry.300000', 'jobs.dead']);
  assert.equal(item.lastError, 'boom');
});

test('an outage uses up no attempts, and a refusal after it still gets all of them', () => {
  const outage = Object.assign(new Error('refused'), { code: 'ECONNREFUSED' });
  let item = { paymentId: 'p' };
  for (let i = 0; i < 10; i++) ({ item } = nextStop(item, outage));
  assert.equal(nextStop(item, outage).exchange, 'jobs.retry.300000');
  assert.equal(nextStop(item, new Error('boom')).exchange, 'jobs.retry.5000');
});

test('one bad record is set aside and the others are handled', async () => {
  const handled = [];
  const failures = await isolateBadData([1, 2, 3, 4, 5], async (part) => {
    if (part.includes(4)) throw Object.assign(new Error('bad'), { code: '22021' });
    handled.push(...part);
  });
  assert.deepEqual(handled, [1, 2, 3, 5]);
  assert.deepEqual(failures.map(({ item }) => item), [4]);
  await assert.rejects(isolateBadData([1], async () => { throw new TypeError('bug'); }), TypeError);
});

test('tenant cache: guessed keys cannot push out a real tenant, even while Postgres is down', async (t) => {
  t.mock.timers.enable({ apis: ['Date'], now: 0 });
  let down = false;
  let loads = 0;
  const find = cached(async (key) => {
    loads++;
    if (down) throw new Error('down');
    return key === 'real' ? { id: 1 } : null;
  });
  assert.deepEqual(await find('real'), { id: 1 });
  for (let i = 0; i < 10_001; i++) assert.equal(await find(`guess-${i}`), null);
  down = true;
  t.mock.timers.setTime(31_000);
  assert.deepEqual(await find('real'), { id: 1 });
  t.mock.timers.setTime(3_600_000);
  assert.deepEqual(await find('real'), { id: 1 }, 'an old value is still better than an outage');
  await assert.rejects(find('new'), /down/);
  assert.ok(loads < 10_010);
});

test('messages: control characters are refused before they reach Postgres', () => {
  const message = {
    paymentId: paymentIdFor('t', 'k'), tenantId: '00000000-0000-4000-8000-00000000000a', tenantSlug: 'alpha', idempotencyKey: 'k',
    requestHash: 'a'.repeat(64), planId: 'pro', name: 'Asha', email: 'a@example.test', amountMinor: 1, currency: 'INR', receivedAt: '2026-01-01',
  };
  assert.equal(isPaymentRequested(message), true);
  for (const email of ['a\u0000b@example.test', 'a@example.test\r\nBcc: x@example.test', 'a@exam\u007fple.test']) {
    assert.equal(isPaymentRequested({ ...message, email }), false);
  }
  assert.equal(isPaymentRequested({ ...message, name: 'Asha\u0000' }), false);
});

test('errors: outages are repeated, bad data is not', () => {
  assert.equal(isTransient({ code: 'ECONNREFUSED' }), true);
  assert.equal(isTransient({ code: '40P01' }), true);
  assert.equal(isTransient({ code: '23505' }), false);
  assert.equal(isBadData({ code: '22P02' }), true);
  assert.equal(isBadData(new TypeError('bug')), false);
});

test('batching: merges, splits and keeps every item', async () => {
  assert.deepEqual(chunk([1, 2, 3, 4, 5], 2), [[1, 2], [3, 4], [5]]);
  async function* source() {
    for (let i = 0; i < 5; i++) yield { messages: [i, i] };
    await sleep(60);
    yield { messages: [5] };
  }
  const groups = [];
  for await (const group of mergeBatches(source(), 4, 20)) groups.push(group.flatMap((batch) => batch.messages));
  assert.deepEqual(groups, [[0, 0, 1, 1], [2, 2, 3, 3], [4, 4], [5]]);

  const flushed = [];
  const batcher = new Batcher(async (items) => { flushed.push(items); }, { maxItems: 2, lingerMs: 5 });
  await Promise.all([1, 2, 3].map((n) => batcher.add(n)));
  assert.deepEqual(flushed, [[1, 2], [3]]);
  const broken = new Batcher(async () => { throw new Error('down'); }, { maxItems: 2, lingerMs: 5 });
  await assert.rejects(broken.add(1), /down/);
});

test('money: whole minor units, shown in the right currency', () => {
  assert.equal(formatMoney(149900, 'INR'), 'INR 1,499.00');
  assert.equal(formatMoney(500, 'JPY'), 'JPY 500');
});
