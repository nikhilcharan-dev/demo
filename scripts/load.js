// Sends a burst of payments, waits until all are processed, then checks that none was lost or
// done twice. Usage: npm run load -- --count=100000 --connections=2000
import cluster from 'node:cluster';
import { randomUUID } from 'node:crypto';
import { setTimeout as sleep } from 'node:timers/promises';
import { parseArgs } from 'node:util';
import amqp from 'amqplib';
import { Pool } from 'undici';
import { paymentIdFor } from '../src/domain/ids.js';
import { RETRY_DELAYS_MS, exchangeNames } from '../src/services/topology.js';

const { values: options } = parseArgs({ options: {
  count: { type: 'string', default: '100000' },
  connections: { type: 'string', default: '2000' },
  processes: { type: 'string', default: '4' },
  timeout: { type: 'string', default: '600' },
} });
const COUNT = Number(options.count);
const PROCESSES = Number(options.processes);
const TENANTS = [
  { id: '00000000-0000-4000-8000-00000000000a', key: process.env.SEED_ALPHA_API_KEY, plans: ['basic', 'pro'] },
  { id: '00000000-0000-4000-8000-00000000000b', key: process.env.SEED_BETA_API_KEY, plans: ['annual'] },
];

async function sendShare({ run, first, last }) {
  const pool = new Pool(process.env.LOAD_API_URL, { connections: Math.ceil(options.connections / PROCESSES), headersTimeout: 15_000, connect: { timeout: 10_000 } });
  const latencies = [];
  const retries = {};
  let next = first;
  let wrongIds = 0;
  await Promise.all(Array.from({ length: Math.ceil(options.connections / PROCESSES) }, async () => {
    while (next < last) {
      const n = next++;
      const tenant = TENANTS[n % 10 < 8 ? 0 : 1];
      const key = `${run}-${n}`;
      const body = JSON.stringify({ planId: tenant.plans[n % tenant.plans.length], customer: { name: `Customer ${n}`, email: `customer${n}@example.test` } });
      // A client that gets no 202 repeats the request with the same key.
      for (let attempt = 0; ; attempt++) {
        const started = performance.now();
        let outcome;
        try {
          const response = await pool.request({ method: 'POST', path: '/v1/payments', body, headers: { 'content-type': 'application/json', 'x-api-key': tenant.key, 'idempotency-key': key } });
          if (response.statusCode === 202) {
            if ((await response.body.json()).id !== paymentIdFor(tenant.id, key)) wrongIds++;
            latencies.push(performance.now() - started);
            break;
          }
          outcome = String(response.statusCode);
          await response.body.dump();
          if (response.statusCode < 500 && response.statusCode !== 429) throw new Error(`Unexpected ${outcome}`);
        } catch (error) {
          if (error.message.startsWith('Unexpected')) throw error;
          outcome = error.code ?? error.name;
        }
        retries[outcome] = (retries[outcome] ?? 0) + 1;
        await sleep(Math.min(2000, 50 * 2 ** attempt) * (0.5 + Math.random()));
      }
    }
  }));
  await pool.close();
  return { latencies, retries, wrongIds };
}

if (cluster.isWorker) {
  process.once('message', async (share) => {
    process.send(await sendShare(share), () => process.disconnect());
  });
} else {
  const { createPool } = await import('../src/services/db.js');
  const db = createPool('worker', { max: 2 });
  // Only the simulator's mail server counts every email it receives.
  const counting = process.env.SMTP_HOST === 'simulator';
  const mailbox = async () => (await (await fetch(`${process.env.GATEWAY_URL}/stats`)).json());
  const before = counting ? await mailbox() : null;
  const run = `load-${randomUUID().slice(0, 8)}`;
  console.log(`Run ${run}: ${COUNT.toLocaleString('en-IN')} payments over ${options.connections} connections`);
  const started = Date.now();
  const seconds = () => (Date.now() - started) / 1000;

  const parts = await Promise.all(Array.from({ length: PROCESSES }, (_, i) => new Promise((resolve, reject) => {
    const worker = cluster.fork();
    worker.once('online', () => worker.send({ run, first: Math.floor(COUNT * i / PROCESSES), last: Math.floor(COUNT * (i + 1) / PROCESSES) }));
    let result;
    worker.on('message', (message) => { result = message; });
    worker.on('exit', () => (result ? resolve(result) : reject(new Error('A load process failed'))));
  })));
  const accepted = seconds();
  const latencies = Float64Array.from(parts.flatMap((part) => part.latencies)).sort();
  const at = (share) => Math.round(latencies[Math.floor((latencies.length - 1) * share)]);
  const retries = {};
  for (const part of parts) for (const [reason, count] of Object.entries(part.retries)) retries[reason] = (retries[reason] ?? 0) + count;
  console.log(`Accepted ${latencies.length} in ${accepted.toFixed(1)} s (${Math.round(COUNT / accepted)}/s), latency p50 ${at(0.5)} ms, p99 ${at(0.99)} ms, retries ${JSON.stringify(retries)}`);

  const read = async () => (await db.query(`
    with mine as (select tenant_id, id, status from payments where idempotency_key like $1)
    select count(*)::int as payments,
      count(*) filter (where m.status = 'RECEIVED')::int as received, count(*) filter (where m.status = 'PENDING')::int as pending,
      count(*) filter (where m.status = 'SUCCESS')::int as success, count(*) filter (where m.status = 'FAILED')::int as failed,
      count(s.payment_id)::int as subscriptions, count(i.payment_id)::int as invoices,
      count(e.payment_id)::int as "invoiceEmails", count(f.payment_id)::int as "failedEmails"
    from mine m
    left join subscriptions s on s.tenant_id = m.tenant_id and s.payment_id = m.id
    left join invoices i on i.tenant_id = m.tenant_id and i.payment_id = m.id
    left join emails_sent e on e.tenant_id = m.tenant_id and e.payment_id = m.id and e.template = 'invoice' and e.status = 'sent'
    left join emails_sent f on f.tenant_id = m.tenant_id and f.payment_id = m.id and f.template = 'payment-failed' and f.status = 'sent'`, [`${run}-%`])).rows[0];

  const reached = {};
  let now;
  while (true) {
    now = await read().catch((error) => { console.log(`Counting failed, trying again: ${error.message}`); });
    if (now) {
      const settled = now.success + now.failed;
      if (now.payments === COUNT) reached.stored ??= seconds();
      if (settled + now.pending === COUNT) reached.charged ??= seconds();
      if (settled === COUNT && now.invoices === now.success) reached.invoiced ??= seconds();
      if (settled === COUNT && now.invoiceEmails === now.success && now.failedEmails === now.failed) reached.emailed ??= seconds();
      if (reached.emailed) break;
    }
    if (seconds() > Number(options.timeout)) break;
    await sleep(Math.max(500, COUNT / 200));
  }
  console.log(`Seconds from the first request: ${Object.entries(reached).map(([stage, s]) => `${stage} ${s.toFixed(1)}`).join(', ')}`);

  // Emails that a dead worker left behind wait up to 90 seconds before they are settled.
  const rabbit = await amqp.connect(process.env.RABBITMQ_URL);
  const channel = await rabbit.createChannel();
  const emailJobsLeft = async () => {
    const queues = await Promise.all(['email.send', ...RETRY_DELAYS_MS.map(exchangeNames().retry)].map((name) => channel.checkQueue(name)));
    const { rows: [{ sending }] } = await db.query("select count(*)::int as sending from emails_sent where status = 'sending'");
    return sending + queues.reduce((sum, queue) => sum + queue.messageCount, 0);
  };
  for (let quiet = 0; quiet < 3 && seconds() < Number(options.timeout);) {
    quiet = await emailJobsLeft() === 0 ? quiet + 1 : 0;
    await sleep(1000);
  }
  await rabbit.close();
  console.log(`Every email job finished after ${seconds().toFixed(1)} s`);

  const { rows: numbering } = await db.query(`
    select t.slug, c.last_no::int as last, count(i.*)::int as invoices, count(distinct i.invoice_no)::int as different, coalesce(max(i.invoice_no), 0)::int as highest
    from tenants t join invoice_counters c on c.tenant_id = t.id left join invoices i on i.tenant_id = t.id group by t.slug, c.last_no order by t.slug`);
  const { rows: [{ waiting }] } = await db.query('select count(*)::int as waiting from outbox');
  const checks = {
    'every accepted request has one payment': now.payments === COUNT && parts.every((part) => part.wrongIds === 0),
    'every payment reached success or failure': now.success + now.failed === COUNT,
    'every success has one subscription, invoice and email': [now.subscriptions, now.invoices, now.invoiceEmails].every((n) => n === now.success),
    'every failure has one email and nothing else': now.failedEmails === now.failed,
    'invoice numbers have no gaps or repeats': numbering.every((t) => t.last === t.invoices && t.different === t.invoices && t.highest === t.invoices),
    'no job is left in the outbox': waiting === 0,
  };
  if (counting) {
    const after = await mailbox();
    const received = after.mail.received - before.mail.received;
    const different = after.mail.unique - before.mail.unique;
    const { rows: [{ recorded }] } = await db.query(`select count(*)::int as recorded from emails_sent e join payments p
      on p.tenant_id = e.tenant_id and p.id = e.payment_id where p.idempotency_key like $1 and e.status = 'sent'`, [`${run}-%`]);
    checks['the mail server received every email exactly once'] = received === different && different === recorded;
    console.log(`Emails recorded as sent: ${recorded}, received: ${received}, different: ${different}, received more than once: ${received - different}`);
    console.log(`Charges repeated with the same key, so not billed twice: ${after.repeatedCharges - before.repeatedCharges}`);
  }
  console.log(JSON.stringify(now));
  for (const [name, passed] of Object.entries(checks)) console.log(`${passed ? 'PASS' : 'FAIL'}  ${name}`);
  await db.end();
  process.exitCode = Object.values(checks).every(Boolean) ? 0 : 1;
}
