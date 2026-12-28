// Whole roles against stand-ins for their services, for failures that are hard to time with real ones.
import assert from 'node:assert/strict';
import { once } from 'node:events';
import { createServer as createHttpServer } from 'node:http';
import { createServer } from 'node:net';
import { test } from 'node:test';
import { setTimeout as sleep } from 'node:timers/promises';
import { config } from '../src/shared/config.js';
import { createGateway } from '../src/services/gateway.js';
import { runApi } from '../src/roles/api.js';
import { createEmailHandler } from '../src/roles/emails.js';
import { runRecheck } from '../src/roles/recheck.js';

async function listen(server) {
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  return server.address().port;
}

/** Points config.gateway.url at a gateway that gives one answer, and returns the paths it was asked for. */
async function fakeGateway(t, status, basePath = '') {
  const paths = [];
  const server = createHttpServer((request, response) => {
    paths.push(`${request.method} ${request.url}`);
    request.resume();
    response.setHeader('content-type', 'application/json').end(JSON.stringify({ status }));
  });
  const { url } = config.gateway;
  config.gateway.url = `http://127.0.0.1:${await listen(server)}${basePath}`;
  t.after(() => {
    config.gateway.url = url;
    server.close();
    server.closeAllConnections();
  });
  return paths;
}

test('gateway: a base path in the URL is kept', async (t) => {
  for (const [basePath, expected] of [['', '/charges'], ['/v1', '/v1/charges'], ['/v1/', '/v1/charges']]) {
    const paths = await fakeGateway(t, 'SUCCESS', basePath);
    const gateway = createGateway();
    await gateway.charge({ paymentId: 'p', tenantSlug: 't', amountMinor: 1, currency: 'INR', email: 'a@example.test' });
    await gateway.find('p');
    await gateway.close();
    assert.deepEqual(paths, [`POST ${expected}`, `GET ${expected}/p`]);
  }
});

/** One round of the recheck role with one due payment. */
async function recheck(t, { attempts, answer }) {
  await fakeGateway(t, answer);
  const stop = new AbortController();
  const reviewed = [];
  const published = [];
  const pool = {
    async query({ name, values }) {
      if (name === 'recheck-review') reviewed.push(...values[1]);
      if (name !== 'recheck-take') return { rows: [] };
      stop.abort(); // The role finishes the round it is in, then stops.
      return { rows: [{ tenantId: 't', paymentId: 'p', attempts }] };
    },
  };
  const producer = { send: async (topic, messages) => { published.push(...messages.map(({ value }) => value.status)); } };
  await runRecheck({ pool, producer, signal: stop.signal });
  return { reviewed, published };
}

test('recheck: a payment that stays pending is reviewed, even if a crash skipped the 8th check', async (t) => {
  assert.deepEqual(await recheck(t, { attempts: 7, answer: 'PENDING' }), { reviewed: [], published: [] });
  assert.deepEqual(await recheck(t, { attempts: 8, answer: 'PENDING' }), { reviewed: ['p'], published: [] });
  assert.deepEqual(await recheck(t, { attempts: 9, answer: 'PENDING' }), { reviewed: ['p'], published: [] });
});

test('recheck: a payment that this check settles is not reviewed', async (t) => {
  assert.deepEqual(await recheck(t, { attempts: 8, answer: 'SUCCESS' }), { reviewed: [], published: ['SUCCESS'] });
  assert.deepEqual(await recheck(t, { attempts: 9, answer: 'FAILED' }), { reviewed: [], published: ['FAILED'] });
});

/** Sends one email for a payment and returns what reached the mail server and emails_sent. */
async function email({ template, status, recordFailures = 0 }) {
  const sent = [];
  const recorded = [];
  let loadText;
  const pool = {
    async query({ name, text, values }) {
      if (name === 'emails-load') {
        loadText = text;
        return { rows: [{
          template, status, sent: false, tenant_id: 't', payment_id: 'p', tenant_name: 'T', plan_name: 'Pro',
          customer_name: 'Asha', customer_email: 'a@example.test', amount_minor: '100', currency: 'INR', failure_reason: null,
        }] };
      }
      if (name === 'emails-claim') return { rows: [{ tenant_id: 't', payment_id: 'p', template, taken_over: false }] };
      if (recordFailures-- > 0) throw new Error('Connection terminated unexpectedly');
      recorded.push(...values[1]);
      return { rows: [] };
    },
  };
  const mail = { send: async ({ subject }) => { sent.push(subject); }, wasAccepted: async () => assert.fail('nothing to ask') };
  const handle = createEmailHandler({ pool, mail, renderer: null, signal: new AbortController().signal });
  const failures = await handle([{ tenantId: 't', paymentId: 'p', template }]);
  return { sent: sent.length, recorded, failures, loadText };
}

test('emails: an outage after sending repeats the record, not the email', async () => {
  const { sent, recorded, failures } = await email({ template: 'payment-failed', status: 'FAILED', recordFailures: 2 });
  assert.deepEqual({ sent, recorded, failures }, { sent: 1, recorded: ['p'], failures: [] });
});

test('emails: "still pending" is not sent once the payment is settled', async () => {
  const waiting = await email({ template: 'payment-pending', status: 'PENDING' });
  assert.equal(waiting.sent, 1);
  assert.match(waiting.loadText, /\bp\.status\b/, 'the status must be loaded');
  for (const status of ['SUCCESS', 'FAILED']) {
    const { sent, recorded, failures } = await email({ template: 'payment-pending', status });
    assert.deepEqual({ sent, recorded, failures }, { sent: 0, recorded: [], failures: [] }, status);
  }
});

test('shutdown: the API answers the requests it has, and accepts no new ones', { timeout: 20_000 }, async (t) => {
  // A Postgres that accepts connections and says nothing keeps the request waiting.
  const waiting = [];
  const postgres = createServer((socket) => { socket.on('error', () => {}); waiting.push(socket); });
  const saved = { postgres: { ...config.postgres }, api: { ...config.api } };
  const probe = createServer();
  const port = await listen(probe);
  await new Promise((resolve) => { probe.close(resolve); });
  Object.assign(config.postgres, { host: '127.0.0.1', port: await listen(postgres) });
  Object.assign(config.api, { host: '127.0.0.1', port, listeners: 1 });
  t.after(() => {
    Object.assign(config.postgres, saved.postgres);
    Object.assign(config.api, saved.api);
    for (const socket of waiting) socket.destroy();
    postgres.close();
  });

  const stop = new AbortController();
  const api = runApi({ signal: stop.signal, processes: 1 });
  const url = `http://127.0.0.1:${port}`;
  while (!(await fetch(`${url}/health`).catch(() => null))?.ok) await sleep(20);

  const request = fetch(`${url}/v1/payments`, {
    method: 'POST', headers: { 'content-type': 'application/json', 'x-api-key': 'k', 'idempotency-key': 'i' }, body: '{}',
  }).then((response) => response.status, (error) => error.cause?.code ?? error.message);
  while (waiting.length === 0) await sleep(10);
  stop.abort();
  await sleep(300);
  const refused = createServer();
  refused.listen(port, '127.0.0.1');
  await once(refused, 'listening'); // Possible only if the API has let go of its port.
  refused.close();
  for (const socket of waiting) socket.destroy(); // Now the waiting request can be answered.
  assert.equal(await request, 503);
  await api;
});
