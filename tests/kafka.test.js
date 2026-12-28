import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { after, test } from 'node:test';
import { Admin, Consumer, ProduceAcks, Producer, stringDeserializers, stringSerializers } from '@platformatic/kafka';
import { config } from '../src/shared/config.js';

const topic = `test.${randomUUID()}`;
const client = { clientId: 'demo-test', bootstrapBrokers: config.kafka.brokers };
const admin = new Admin(client);
const producer = new Producer({ ...client, serializers: stringSerializers });
const consumer = new Consumer({ ...client, groupId: topic, deserializers: stringDeserializers });

after(async () => {
  await consumer.close(true);
  await producer.close();
  await admin.deleteTopics({ topics: [topic] });
  await admin.close();
});

test('every message arrives, in order for each payment', { timeout: 30_000 }, async () => {
  await admin.createTopics({ topics: [topic], partitions: 6, replicas: 1 });
  const payments = 50;
  const steps = 4;
  for (let step = 0; step < steps; step++) {
    await producer.send({
      acks: ProduceAcks.ALL,
      messages: Array.from({ length: payments }, (_, i) => ({ topic, key: `payment-${i}`, value: String(step) })),
    });
  }

  const seen = new Map();
  const partitions = new Set();
  let count = 0;
  const stream = await consumer.consume({ topics: [topic], mode: 'earliest', autocommit: true });
  for await (const message of stream) {
    seen.set(message.key, [...(seen.get(message.key) ?? []), message.value]);
    partitions.add(message.partition);
    if (++count === payments * steps) break;
  }

  assert.equal(seen.size, payments);
  for (const [key, values] of seen) assert.deepEqual(values, ['0', '1', '2', '3'], key);
  assert.ok(partitions.size > 1, 'messages should spread over partitions');
});
