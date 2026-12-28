import assert from 'node:assert/strict';
import { test } from 'node:test';
import { setTimeout as sleep } from 'node:timers/promises';
import { Batcher, chunk, mergeBatches } from '../src/shared/batching.js';
import { isBadData, isTransient, isolateBadData } from '../src/shared/errors.js';
import { paymentIdFor } from '../src/domain/ids.js';
import { sendOnce } from '../src/services/email-claims.js';
import { decode } from '../src/services/kafka.js';
import { formatMoney } from '../src/domain/money.js';
import { createLimiter } from '../src/services/mail.js';
import { nextStop } from '../src/services/rabbit.js';
import { compileRules, transition } from '../src/domain/rules.js';
import { isPaymentRequested } from '../src/domain/schemas.js';
import { cached, createRateLimiter } from '../src/domain/tenants.js';
import { sign, verify } from '../src/domain/webhook-signature.js';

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

test('rules: a value that a fact can never have is refused, so no rule is silently dead', () => {
  const then = [{ job: 'subscription.activate' }];
  for (const when of [
    { status: 'success' }, { status: { in: ['SUCCESS', 'PAID'] } }, { status: { in: [] } }, { status: { in: 'SUCCESS' } }, { status: null },
    { source: 'email' }, { planId: '' }, { planId: 7 }, { currency: 'inr' }, { currency: { gt: 'INR' } },
    { amountMinor: '100' }, { amountMinor: { gte: '100' } }, { amountMinor: { lt: 10.5 } }, { amountMinor: { gt: null } },
  ]) assert.throws(() => compileRules([{ name: 'typo', when, then }]), /Rule 1 \(typo\)/, JSON.stringify(when));
  const evaluate = compileRules([{ when: { status: { ne: 'FAILED' }, source: { in: ['charge', 'webhook'] }, planId: 'pro', amountMinor: { gt: 0, lte: 149900 }, currency: 'INR' }, then }]);
  assert.deepEqual(evaluate(facts), then);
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

test('tenant cache: a flood of guessed keys refuses new keys, and known tenants still refresh', async (t) => {
  t.mock.timers.enable({ apis: ['Date'], now: 0 });
  let version = 1;
  const find = cached((key) => (key === 'real' ? Promise.resolve({ version }) : new Promise(() => {})));
  assert.deepEqual(await find('real'), { version: 1 });
  for (let i = 0; i < 1000; i++) find(`guess-${i}`);
  await assert.rejects(find('one-more'), /Too many tenant lookups/);
  version = 2;
  t.mock.timers.setTime(31_000);
  assert.deepEqual(await find('real'), { version: 1 }, 'the last value while it refreshes');
  assert.deepEqual(await find('real'), { version: 2 }, 'the refresh was not refused');
});

test('dead messages: an object stays an object, so it can be replayed', () => {
  const isValid = Object.assign(() => false, { errors: [{ instancePath: '', message: 'must NOT have additional properties' }] });
  const newer = { paymentId: 'p', added: 'by a newer version' };
  assert.deepEqual(decode({ value: JSON.stringify(newer) }, isValid), { dead: newer, error: 'invalid message:  must NOT have additional properties' });
  // The replay reads value.paymentId, so these must stay text.
  for (const value of ['null', '[1]', '7', '"text"', 'not json']) assert.equal(decode({ value }, isValid).dead, value);
  assert.deepEqual(decode({ value: '{"a":1}' }, () => true), { value: { a: 1 } });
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

test('emails: sent once, and after a dead worker only if the mail server does not have it', async () => {
  const attempt = async ({ state, wanted, accepted: known = false, sendError, searchError }) => {
    const calls = [];
    const step = (name, result, error) => async () => { calls.push(name); if (error) throw error; return result; };
    let failure = null;
    const accepted = await sendOnce({
      wanted,
      claim: async () => state, wasAccepted: step('ask', known, searchError), send: step('send', null, sendError), release: step('release'),
    }).catch((error) => { failure = error; });
    if (accepted) calls.push('mark');
    return { calls, failure };
  };
  assert.deepEqual((await attempt({ state: 'new' })).calls, ['send', 'mark']);
  assert.deepEqual((await attempt({ state: 'unknown', accepted: true })).calls, ['ask', 'mark']);
  assert.deepEqual((await attempt({ state: 'unknown' })).calls, ['ask', 'send', 'mark']);
  // Nobody can say whether it went out: do not send.
  assert.deepEqual((await attempt({ state: 'unknown', searchError: new Error('down') })).calls, ['ask']);
  // No longer wanted: never send it, but do not leave the claim behind.
  assert.deepEqual((await attempt({ state: 'unknown', wanted: false })).calls, ['ask', 'release']);
  assert.deepEqual((await attempt({ state: 'unknown', wanted: false, accepted: true })).calls, ['ask', 'mark']);
  // Refused: free it for the next try. No answer: keep the claim, so the next try asks first.
  assert.deepEqual((await attempt({ state: 'new', sendError: Object.assign(new Error('no'), { responseCode: 550 }) })).calls, ['send', 'release']);
  assert.deepEqual((await attempt({ state: 'new', sendError: Object.assign(new Error('lost'), { code: 'ESOCKET' }) })).calls, ['send']);
  const { calls, failure } = await attempt({ state: 'taken' });
  assert.deepEqual(calls, []);
  assert.equal(nextStop({ paymentId: 'p', waits: 9 }, failure).exchange, 'jobs.retry.30000');
});

test('the limiter never runs more tasks than allowed and finishes them all', async () => {
  const limit = createLimiter(3);
  let running = 0;
  let most = 0;
  const results = await Promise.allSettled(Array.from({ length: 20 }, (_, i) => limit(async () => {
    most = Math.max(most, ++running);
    await sleep(2);
    running--;
    if (i % 5 === 0) throw new Error('failed');
    return i;
  })));
  assert.equal(most, 3);
  assert.equal(results.filter((r) => r.status === 'fulfilled').length, 16);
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
