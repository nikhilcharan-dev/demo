import { Admin } from '@platformatic/kafka';
import amqp from 'amqplib';
import { config } from '../src/shared/config.js';
import { createQueues, createTopics } from '../src/services/topology.js';

const admin = new Admin({ clientId: 'demo-topology', bootstrapBrokers: config.kafka.brokers });
try {
  const created = await createTopics(admin, config.kafka);
  console.log(`Kafka topics created: ${created.join(', ') || 'none, all exist'}`);
} finally {
  await admin.close();
}

const connection = await amqp.connect(config.rabbitmq.url);
try {
  const channel = await connection.createChannel();
  const queues = await createQueues(channel);
  await channel.close();
  console.log(`RabbitMQ queues ready: ${queues.length}`);
} finally {
  await connection.close();
}
