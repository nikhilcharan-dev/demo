import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { after, before, test } from 'node:test';
import { setTimeout as sleep } from 'node:timers/promises';
import amqp from 'amqplib';
import { config } from '../src/shared/config.js';
import { createQueues, exchangeNames } from '../src/services/topology.js';

// Same definitions as the real queues, under a throwaway prefix and with a short delay.
const prefix = `test.${randomUUID()}.`;
const DELAY = 1000;
const JOB = 'email.send';
const exchanges = exchangeNames(prefix);
let connection;
let channel;
let queues = [];

before(async () => {
  connection = await amqp.connect(config.rabbitmq.url);
  channel = await connection.createConfirmChannel();
  queues = await createQueues(channel, { prefix, jobs: [JOB, 'invoice.create'], retryDelays: [DELAY] });
});

after(async () => {
  for (const queue of queues) await channel.deleteQueue(queue);
  for (const exchange of [exchanges.jobs, exchanges.dead, exchanges.retry(DELAY)]) await channel.deleteExchange(exchange);
  await connection.close();
});

const publish = async (exchange, body) => {
  channel.publish(exchange, JOB, Buffer.from(body), { persistent: true, mandatory: true });
  await channel.waitForConfirms();
};

async function take(queue, timeoutMs = 8000) {
  const end = Date.now() + timeoutMs;
  while (Date.now() < end) {
    const message = await channel.get(`${prefix}${queue}`);
    if (message) return message;
    await sleep(50);
  }
  throw new Error(`Nothing arrived in ${queue} within ${timeoutMs} ms`);
}

test('a job reaches its own queue only', async () => {
  await publish(exchanges.jobs, 'routed');
  const message = await take(JOB);
  assert.equal(message.content.toString(), 'routed');
  channel.ack(message);
  assert.equal(await channel.get(`${prefix}invoice.create`), false);
});

test('a rejected job lands in the dead queue', async () => {
  await publish(exchanges.jobs, 'broken');
  channel.nack(await take(JOB), false, false);
  const message = await take(`${JOB}.dead`);
  assert.equal(message.content.toString(), 'broken');
  channel.ack(message);
});

test('a retried job waits, then returns to its own queue', async () => {
  const start = Date.now();
  await publish(exchanges.retry(DELAY), 'again');
  assert.equal(await channel.get(`${prefix}${JOB}`), false);
  const message = await take(JOB);
  assert.equal(message.content.toString(), 'again');
  assert.ok(Date.now() - start >= DELAY - 50, 'returned before the delay ended');
  channel.ack(message);
});
