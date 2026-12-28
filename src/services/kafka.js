// The only file that knows which Kafka client is used.
import {
  Consumer, ProduceAcks, Producer, stringDeserializers, stringSerializers,
} from '@platformatic/kafka';
import { mergeBatches } from '../shared/batching.js';
import { config } from '../shared/config.js';
import { isolateBadData, retryTransient, transient } from '../shared/errors.js';
import { log } from '../shared/log.js';
import { TOPICS } from './topology.js';

export function createProducer(options = {}) {
  const producer = new Producer({
    clientId: 'demo',
    bootstrapBrokers: config.kafka.brokers,
    serializers: stringSerializers,
    acks: ProduceAcks.ALL,
    // Calls made within 5 ms share one request, which is what makes a burst cheap.
    linger: 5,
    batchMaxBytes: 256 * 1024,
    sendTimeout: 10_000,
    ...options,
  });
  return {
    /** Resolves once Kafka has confirmed every message. */
    async send(topic, messages) {
      try {
        await producer.send({ messages: messages.map(({ key, value }) => ({ topic, key, value: JSON.stringify(value) })) });
      } catch (error) {
        throw transient(`Kafka did not confirm: ${error.message}`, error);
      }
    },
    close: () => producer.close(),
  };
}

/**
 * Returns { value }, or { dead, error }. An object that fails the check is kept as an object, so it
 * can be replayed once the cause is fixed. Anything else is kept as text and is never replayed.
 */
export function decode(message, isValid) {
  try {
    const value = JSON.parse(message.value);
    if (isValid(value)) return { value };
    const isObject = value !== null && typeof value === 'object' && !Array.isArray(value);
    return { dead: isObject ? value : message.value, error: `invalid message: ${isValid.errors[0].instancePath} ${isValid.errors[0].message}` };
  } catch (error) {
    return { dead: message.value, error: `invalid JSON: ${error.message}` };
  }
}

/**
 * Calls handle(values) with batches and commits offsets only after it succeeds, so a crash
 * repeats work and never skips it. Handlers must therefore be safe to repeat.
 * handle may return [{ item, error }] for messages that can never be processed.
 */
export async function consumeBatches({ topic, group, isValid, handle, producer, signal }) {
  const consumer = new Consumer({
    clientId: 'demo',
    groupId: group,
    bootstrapBrokers: config.kafka.brokers,
    deserializers: stringDeserializers,
    autocommit: false,
    // A crashed worker's partitions wait this long before another worker takes them over.
    sessionTimeout: 10_000,
    heartbeatInterval: 2_000,
    rebalanceTimeout: 30_000,
    maxWaitTime: 500,
    highWaterMark: config.batchSize * 4,
  });

  let stream;
  const stop = () => stream?.close().catch(() => {});
  try {
    stream = await consumer.consume({ topics: [topic], mode: 'committed', fallbackMode: 'earliest', batch: config.batchSize });
    signal.addEventListener('abort', stop, { once: true });
    // The signal may have come while the consumer was still joining its group.
    if (signal.aborted) return;
    for await (const batches of mergeBatches(stream, config.batchSize, 10)) {
      const values = [];
      const dead = [];
      const offsets = new Map();
      for (const batch of batches) {
        for (const message of batch.messages) {
          const { value, dead: refused, error } = decode(message, isValid);
          if (error) dead.push({ value: refused, reason: error });
          else values.push(value);
        }
        offsets.set(batch.partition, {
          topic, partition: batch.partition, offset: batch.lastOffset + 1n, leaderEpoch: batch.leaderEpoch,
        });
      }
      if (values.length > 0) {
        const rejected = await isolateBadData(values, (part) => retryTransient(() => handle(part), signal, group));
        dead.push(...rejected.map(({ item, error }) => ({ value: item, reason: error.message })));
      }
      if (dead.length > 0) {
        log.error({ group, count: dead.length, reason: dead[0].reason }, 'messages moved to payments.dead');
        await retryTransient(() => producer.send(TOPICS.dead, dead.map((item, i) => ({ key: String(i), value: { topic, ...item } }))), signal, group);
      }
      await consumer.commit({ offsets: [...offsets.values()] });
      if (signal.aborted) break;
    }
  } finally {
    signal.removeEventListener('abort', stop);
    await consumer.close(true).catch((error) => log.warn({ group, error: error.message }, 'consumer close failed'));
  }
}
