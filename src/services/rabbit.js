import { once } from 'node:events';
import amqp from 'amqplib';
import { config } from '../shared/config.js';
import { isTransient, isolateBadData, retryTransient } from '../shared/errors.js';
import { log } from '../shared/log.js';
import { RETRY_DELAYS_MS, exchangeNames } from './topology.js';

const exchanges = exchangeNames();
const CONFIRM_TIMEOUT_MS = 30_000;

/** Publishes persistent messages and resolves once RabbitMQ has stored them in a queue. */
export async function createPublisher(connection) {
  const channel = await connection.createConfirmChannel();
  channel.on('error', () => {}); // Also rejects the pending confirms, where it is handled.
  const returned = new Set();
  // Without this, a message no queue accepts would be confirmed and then dropped.
  channel.on('return', (message) => returned.add(message.properties.messageId));
  let sequence = 0;

  const publishAll = (messages) => Promise.all(messages.map(({ exchange, job, items }) => new Promise((resolve, reject) => {
    const messageId = String(sequence++);
    channel.publish(exchange, job, Buffer.from(JSON.stringify({ items })), {
      persistent: true, mandatory: true, messageId, contentType: 'application/json',
    }, (error) => {
      if (error) reject(error);
      else if (returned.delete(messageId)) reject(new Error(`No queue accepts ${job} from ${exchange}. Run "npm run topology".`));
      else resolve();
    });
  })));

  return async (messages) => {
    let timer;
    const tooSlow = new Promise((_, reject) => {
      timer = setTimeout(() => reject(new Error('RabbitMQ did not confirm in time')), CONFIRM_TIMEOUT_MS);
    });
    try {
      await Promise.race([publishAll(messages), tooSlow]);
    } finally {
      clearTimeout(timer);
    }
  };
}

/**
 * Where a failed job goes next. A refusal gets three more attempts, then the dead queue. An outage
 * is not the job's fault, so it waits as long as the outage lasts and uses up no attempts.
 */
export function nextStop(item, error) {
  const outage = isTransient(error);
  const count = (outage ? item.waits : item.attempt) ?? 0;
  const next = { ...item, [outage ? 'waits' : 'attempt']: count + 1, lastError: String(error.message).slice(0, 300) };
  // A job that only has to wait for another worker names its own delay.
  const delay = error.retryInMs ?? RETRY_DELAYS_MS[outage ? Math.min(count, RETRY_DELAYS_MS.length - 1) : count];
  return { exchange: delay ? exchanges.retry(delay) : exchanges.dead, item: next };
}

/**
 * Calls handle(items) for each message. It returns [{ item, error }] for the jobs that failed;
 * only those are retried. A message is acknowledged after its failures are stored elsewhere, so
 * a crash repeats jobs and never drops them.
 *
 * With mergeUpTo, waiting messages are handled together, one group at a time. That suits
 * database work, where one large transaction is far cheaper than many small ones.
 */
export async function consumeJobs({ job, prefetch, mergeUpTo, handle, signal }) {
  const connection = await amqp.connect(config.rabbitmq.url);
  const lost = new Promise((_, reject) => {
    connection.on('error', reject);
    connection.on('close', () => reject(new Error('RabbitMQ connection closed')));
  });
  lost.catch(() => {});
  const running = new Set();
  const finished = new AbortController();
  try {
    const publish = await createPublisher(connection);
    const channel = await connection.createChannel();
    await channel.prefetch(prefetch);
    let fail;
    const failed = new Promise((_, reject) => { fail = reject; });
    failed.catch(() => {}); // It can fail before anything waits for it.
    channel.on('error', fail);

    const process = async (messages) => {
      const items = messages.flatMap((message) => message.items);
      const failures = await isolateBadData(items, (part) => retryTransient(() => handle(part), signal, job));
      if (failures.length > 0) {
        const stops = Map.groupBy(failures.map(({ item, error }) => nextStop(item, error)), (stop) => stop.exchange);
        log.warn({ job, count: failures.length, error: String(failures[0].error?.message) }, 'jobs failed');
        await publish([...stops].map(([exchange, group]) => ({ exchange, job, items: group.map((stop) => stop.item) })));
      }
      for (const message of messages) channel.ack(message.raw);
    };
    const start = (work) => {
      const task = work.catch(fail).finally(() => running.delete(task));
      running.add(task);
    };

    const waiting = [];
    let merging = false;
    const mergeWaiting = async () => {
      if (merging) return;
      merging = true;
      // Messages still waiting at shutdown are not acknowledged, so RabbitMQ delivers them again.
      while (waiting.length > 0 && !signal.aborted) {
        const group = [waiting.shift()];
        let size = group[0].items.length;
        while (waiting.length > 0 && size + waiting[0].items.length <= mergeUpTo) {
          group.push(waiting.shift());
          size += group.at(-1).items.length;
        }
        await process(group);
      }
      merging = false;
    };

    const { consumerTag } = await channel.consume(job, (raw) => {
      if (!raw) return fail(new Error(`RabbitMQ cancelled the ${job} consumer`));
      let items;
      try {
        ({ items } = JSON.parse(raw.content.toString()));
      } catch {
        return channel.nack(raw, false, false); // To the dead queue.
      }
      const message = { raw, items };
      if (!mergeUpTo) return start(process([message]));
      waiting.push(message);
      return start(mergeWaiting());
    });

    const stopped = signal.aborted ? Promise.resolve() : once(signal, 'abort', { signal: finished.signal }).catch(() => {});
    await Promise.race([stopped, lost, failed]);
    await channel.cancel(consumerTag);
    await Promise.all(running);
    await channel.close();
  } finally {
    finished.abort();
    await connection.close().catch(() => {});
  }
}

export { exchanges };
