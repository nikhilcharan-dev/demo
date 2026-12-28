// The single definition of every Kafka topic and RabbitMQ queue.

const DAY = 24 * 60 * 60 * 1000;

export const TOPICS = {
  requested: 'payments.requested',
  status: 'payments.status',
  // Messages that can never be processed: malformed, or about an unknown payment.
  dead: 'payments.dead',
};

export const JOBS = ['payment.charge', 'subscription.activate', 'invoice.create', 'email.send'];

export const RETRY_DELAYS_MS = [5_000, 30_000, 300_000];

export async function createTopics(admin, { partitions, replication }) {
  const existing = new Set(await admin.listTopics());
  const missing = Object.values(TOPICS).filter((topic) => !existing.has(topic));
  if (missing.length === 0) return missing;
  await admin.createTopics({
    topics: missing,
    partitions,
    replicas: replication,
    configs: [
      { name: 'retention.ms', value: String(7 * DAY) },
      // With three brokers, a write counts only once two of them have it.
      { name: 'min.insync.replicas', value: String(Math.max(1, replication - 1)) },
    ],
  });
  return missing;
}

export const exchangeNames = (prefix = '') => ({
  jobs: `${prefix}jobs`,
  dead: `${prefix}jobs.dead`,
  retry: (delayMs) => `${prefix}jobs.retry.${delayMs}`,
});

/**
 * jobs --> one queue per job. A rejected job goes to "<job>.dead" for inspection.
 * To retry later, publish to jobs.retry.<delay> with the same routing key: the message waits
 * there, expires, and returns to its own queue.
 */
export async function createQueues(channel, { prefix = '', jobs = JOBS, retryDelays = RETRY_DELAYS_MS } = {}) {
  const exchanges = exchangeNames(prefix);
  const queues = [];
  // Quorum queues with at-least-once dead-lettering keep the message until the target has it.
  const quorum = (deadLetterExchange) => ({
    'x-queue-type': 'quorum',
    ...(deadLetterExchange && {
      'x-dead-letter-exchange': deadLetterExchange,
      'x-dead-letter-strategy': 'at-least-once',
      'x-overflow': 'reject-publish',
    }),
  });
  const declare = async (name, args) => {
    await channel.assertQueue(name, { durable: true, arguments: args });
    queues.push(name);
  };

  await channel.assertExchange(exchanges.jobs, 'direct', { durable: true });
  await channel.assertExchange(exchanges.dead, 'direct', { durable: true });

  for (const job of jobs) {
    await declare(`${prefix}${job}.dead`, quorum());
    await channel.bindQueue(`${prefix}${job}.dead`, exchanges.dead, job);
    await declare(`${prefix}${job}`, quorum(exchanges.dead));
    await channel.bindQueue(`${prefix}${job}`, exchanges.jobs, job);
  }
  for (const delay of retryDelays) {
    const name = exchanges.retry(delay);
    await channel.assertExchange(name, 'fanout', { durable: true });
    await declare(name, { ...quorum(exchanges.jobs), 'x-message-ttl': delay });
    await channel.bindQueue(name, name, '');
  }
  return queues;
}

/** Jobs per RabbitMQ message. Slow external calls use small groups, database work large ones. */
export const JOBS_PER_MESSAGE = {
  'payment.charge': 50,
  'subscription.activate': 500,
  'invoice.create': 500,
  'email.send': 50,
};
