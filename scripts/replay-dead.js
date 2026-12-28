// Puts dead jobs and dead Kafka messages back where they came from. Run it after fixing the cause.
import { Consumer, stringDeserializers } from '@platformatic/kafka';
import amqp from 'amqplib';
import { config } from '../src/shared/config.js';
import { createPublisher, exchanges } from '../src/services/rabbit.js';
import { createProducer } from '../src/services/kafka.js';
import { JOBS, TOPICS } from '../src/services/topology.js';

const connection = await amqp.connect(config.rabbitmq.url);
try {
  const channel = await connection.createChannel();
  const publish = await createPublisher(connection);
  for (const job of JOBS) {
    let count = 0;
    // Only what is there now, so a job that dies again is not replayed forever.
    const { messageCount } = await channel.checkQueue(`${job}.dead`);
    for (let i = 0; i < messageCount; i++) {
      const message = await channel.get(`${job}.dead`);
      if (!message) break;
      const items = JSON.parse(message.content).items.map(({ attempt, waits, lastError, ...item }) => item);
      await publish([{ exchange: exchanges.jobs, job, items }]);
      channel.ack(message);
      count += items.length;
    }
    console.log(`${job}: ${count} replayed`);
  }
  await channel.close();
} finally {
  await connection.close();
}

const consumer = new Consumer({
  clientId: 'demo-replay', groupId: 'replay', bootstrapBrokers: config.kafka.brokers, deserializers: stringDeserializers, autocommit: false, maxWaitTime: 200,
});
const producer = createProducer();
try {
  // Read up to where the topic ends now, so a message that dies again is not replayed forever.
  const [ends, starts, committed] = await Promise.all([
    consumer.listOffsets({ topics: [TOPICS.dead], timestamp: -1n }),
    consumer.listOffsets({ topics: [TOPICS.dead], timestamp: -2n }),
    consumer.listCommittedOffsets({ topics: [{ topic: TOPICS.dead, partitions: Array.from({ length: config.kafka.partitions }, (_, i) => i) }] }),
  ]);
  const left = new Map();
  ends.get(TOPICS.dead).forEach((end, partition) => {
    const done = committed.get(TOPICS.dead)?.[partition] ?? -1n;
    if (end > (done >= 0n ? done : starts.get(TOPICS.dead)[partition])) left.set(partition, end);
  });
  let replayed = 0;
  let malformed = 0;
  if (left.size > 0) {
    const stream = await consumer.consume({ topics: [TOPICS.dead], mode: 'committed', fallbackMode: 'earliest', batch: 500 });
    for await (const batch of stream) {
      const end = left.get(batch.partition);
      const messages = batch.messages.filter((message) => end !== undefined && message.offset < end).map((message) => JSON.parse(message.value));
      // A message that was not even a JSON object is kept as text and cannot work the second time.
      const usable = messages.filter(({ value }) => typeof value === 'object');
      malformed += messages.length - usable.length;
      for (const topic of new Set(usable.map((message) => message.topic))) {
        await producer.send(topic, usable.filter((message) => message.topic === topic).map(({ value }) => ({ key: value.paymentId, value })));
      }
      replayed += usable.length;
      if (messages.length > 0) {
        const next = messages.length === batch.messages.length ? batch.lastOffset + 1n : end;
        await consumer.commit({ offsets: [{ topic: TOPICS.dead, partition: batch.partition, offset: next, leaderEpoch: batch.leaderEpoch }] });
        if (next >= end) left.delete(batch.partition);
      }
      if (left.size === 0) break;
    }
  }
  console.log(`${TOPICS.dead}: ${replayed} replayed, ${malformed} malformed and skipped`);
} finally {
  await producer.close();
  await consumer.close(true);
}
