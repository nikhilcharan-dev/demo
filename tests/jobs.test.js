// consumeJobs against real RabbitMQ, in a throwaway virtual host with its own queues.
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { after, before, test } from 'node:test';
import { setTimeout as sleep } from 'node:timers/promises';
import amqp from 'amqplib';

const vhost = `test-${randomUUID().slice(0, 8)}`;
const management = (method, path) => fetch(`http://127.0.0.1:${process.env.RABBITMQ_UI_PORT}/api/${path}`, {
  method, headers: { authorization: `Basic ${btoa(`${process.env.RABBITMQ_USER}:${process.env.RABBITMQ_PASSWORD}`)}` },
});
process.env.RABBITMQ_URL = `${process.env.RABBITMQ_URL}/${vhost}`; // Before the modules below read it.
const { consumeJobs, createPublisher, exchanges } = await import('../src/services/rabbit.js');
const { createQueues } = await import('../src/services/topology.js');

let connection;
let channel;
let publish;
before(async () => {
  assert.equal((await management('PUT', `vhosts/${vhost}`)).status, 201);
  connection = await amqp.connect(process.env.RABBITMQ_URL);
  channel = await connection.createChannel();
  await createQueues(channel);
  publish = await createPublisher(connection);
});
after(async () => {
  await connection?.close();
  await management('DELETE', `vhosts/${vhost}`);
});

const send = (job, ...groups) => publish(groups.map((items) => ({ exchange: exchanges.jobs, job, items })));
const ready = async (queue) => (await channel.checkQueue(queue)).messageCount;
async function until(check) {
  for (let i = 0; i < 100; i++) {
    if (await check()) return;
    await sleep(50);
  }
  assert.fail('timed out');
}

/** Runs a consumer until done() is true, then stops it the way the app does. */
async function run(options, done) {
  const stop = new AbortController();
  const consumer = consumeJobs({ prefetch: 50, signal: stop.signal, ...options });
  await Promise.race([until(done), consumer]);
  stop.abort();
  await consumer;
}

test('merged messages: all handled once, only the failed job is retried, all acknowledged', async () => {
  const job = 'invoice.create';
  await send(job, [{ id: 1 }, { id: 2 }], [{ id: 3 }], [{ id: 4 }, { id: 5 }]);
  const calls = [];
  await run({ job, mergeUpTo: 100, async handle(items) {
    calls.push(items.map((item) => item.id));
    await sleep(100);
    return items.filter((item) => item.id === 3).map((item) => ({ item, error: new Error('refused') }));
  } }, async () => calls.flat().length === 5 && await ready('jobs.retry.5000') === 1);
  assert.deepEqual(calls.flat().sort(), [1, 2, 3, 4, 5]);
  assert.ok(calls.length < 3, 'waiting messages are merged');
  assert.equal(await ready(job), 0);
  const retry = await channel.get('jobs.retry.5000', { noAck: true });
  assert.deepEqual(JSON.parse(retry.content), { items: [{ id: 3, attempt: 1, lastError: 'refused' }] });
});

test('one record that Postgres refuses does not take the merged others with it', async () => {
  const job = 'subscription.activate';
  await send(job, [{ id: 1 }, { id: 2 }], [{ id: 'bad' }], [{ id: 3 }]);
  const handled = [];
  await run({ job, mergeUpTo: 100, async handle(items) {
    if (items.some((item) => item.id === 'bad')) throw Object.assign(new Error('invalid'), { code: '22P02' });
    handled.push(...items.map((item) => item.id));
  } }, async () => handled.length === 3 && await ready('jobs.retry.5000') === 1);
  assert.deepEqual(handled.sort(), [1, 2, 3]);
  await channel.purgeQueue('jobs.retry.5000');
});

test('an outage holds the message and repeats the work until the service is back', async () => {
  const job = 'email.send';
  await send(job, [{ id: 1 }]);
  let calls = 0;
  await run({ job, async handle() {
    if (++calls < 4) throw Object.assign(new Error('refused'), { code: 'ECONNREFUSED' });
  } }, async () => calls === 4);
  assert.equal(await ready(job), 0);
  assert.equal(await ready('jobs.retry.5000'), 0);
});

test('a message that is not JSON goes to the dead queue and the next one is handled', async () => {
  const job = 'payment.charge';
  channel.sendToQueue(job, Buffer.from('not json'));
  await send(job, [{ id: 1 }]);
  let handled = 0;
  await run({ job, async handle(items) { handled += items.length; } }, async () => handled === 1 && await ready(`${job}.dead`) === 1);
});

test('a consumer that fails gives its messages back', async () => {
  const job = 'email.send';
  await send(job, [{ id: 1 }]);
  await assert.rejects(run({ job, async handle() { throw new TypeError('bug'); } }, () => false), /bug/);
  await until(async () => await ready(job) === 1);
});
