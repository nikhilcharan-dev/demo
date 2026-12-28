import { createConnection } from 'node:net';
import { Admin } from '@platformatic/kafka';
import amqp from 'amqplib';
import { config } from '../src/shared/config.js';
import { createPool } from '../src/services/db.js';
import { JOBS, RETRY_DELAYS_MS, TOPICS, exchangeNames } from '../src/services/topology.js';

const checks = {
  async Postgres() {
    const pool = createPool('worker', { max: 1 });
    try {
      const { rows } = await pool.query('select slug from tenants order by slug');
      if (rows.length < 2) throw new Error('sample tenants missing, run "npm run seed"');
      return `tenants ${rows.map((row) => row.slug).join(', ')}`;
    } finally {
      await pool.end();
    }
  },
  async Kafka() {
    const admin = new Admin({ clientId: 'demo-check', bootstrapBrokers: config.kafka.brokers, retries: 1 });
    try {
      const { topics } = await admin.metadata({ topics: Object.values(TOPICS) });
      return Object.values(TOPICS).map((name) => {
        const count = topics.get(name)?.partitionsCount;
        if (count !== config.kafka.partitions) throw new Error(`${name} has ${count ?? 0} partitions, expected ${config.kafka.partitions}`);
        return `${name} (${count} partitions)`;
      }).join(', ');
    } finally {
      await admin.close();
    }
  },
  async RabbitMQ() {
    const connection = await amqp.connect(config.rabbitmq.url);
    // checkQueue closes the channel when a queue is missing; the rejection below reports it.
    connection.on('error', () => {});
    try {
      const channel = await connection.createChannel();
      channel.on('error', () => {});
      const names = [...JOBS.flatMap((job) => [job, `${job}.dead`]), ...RETRY_DELAYS_MS.map(exchangeNames().retry)];
      for (const name of names) await channel.checkQueue(name);
      return `${names.length} queues`;
    } finally {
      await connection.close().catch(() => {});
    }
  },
  Mail: () => new Promise((resolve, reject) => {
    const socket = createConnection(config.smtp);
    socket.setTimeout(3000, () => socket.destroy(new Error('no SMTP greeting')));
    socket.once('error', reject);
    socket.once('data', (data) => {
      socket.end('QUIT\r\n');
      if (data.toString().startsWith('220')) resolve('accepts SMTP');
      else reject(new Error(`unexpected greeting: ${data}`));
    });
  }),
};

const results = await Promise.allSettled(Object.values(checks).map((check) => check()));
Object.keys(checks).forEach((name, i) => {
  const { status, value, reason } = results[i];
  console.log(`${status === 'fulfilled' ? 'OK  ' : 'FAIL'}  ${name.padEnd(9)} ${value ?? reason?.message}`);
});
if (results.some((result) => result.status === 'rejected')) process.exitCode = 1;
