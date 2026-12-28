import { setTimeout as sleep } from 'node:timers/promises';
import amqp from 'amqplib';
import { chunk } from '../shared/batching.js';
import { config } from '../shared/config.js';
import { transaction } from '../services/db.js';
import { createPublisher, exchanges } from '../services/rabbit.js';
import { JOBS_PER_MESSAGE } from '../services/topology.js';

const TAKE = {
  name: 'relay-take',
  text: 'select id, job, items from outbox order by id limit 20 for update skip locked',
};

/**
 * Moves jobs from the outbox to RabbitMQ. Rows are deleted only after RabbitMQ confirms them, so
 * a crash publishes a job twice at worst. Several relays can run: each skips the others' rows.
 */
export async function runRelay({ pool, signal }) {
  const connection = await amqp.connect(config.rabbitmq.url);
  let lost;
  connection.on('error', (error) => { lost = error; });
  connection.on('close', () => { lost ??= new Error('RabbitMQ connection closed'); });
  try {
    const publish = await createPublisher(connection);
    let idle = 0;
    while (!signal.aborted) {
      if (lost) throw lost;
      const moved = await transaction(pool, async (client) => {
        const { rows } = await client.query(TAKE);
        if (rows.length === 0) return 0;
        await publish(rows.flatMap(({ job, items }) =>
          chunk(items, JOBS_PER_MESSAGE[job]).map((part) => ({ exchange: exchanges.jobs, job, items: part }))));
        await client.query({ name: 'relay-delete', text: 'delete from outbox where id = any($1)', values: [rows.map((row) => row.id)] });
        return rows.length;
      });
      // Busy: no wait. Idle: slow down to five checks a second.
      idle = moved ? 0 : Math.min(idle + 1, 10);
      if (idle) await sleep(20 * idle, null, { signal }).catch(() => {});
    }
  } finally {
    await connection.close().catch(() => {});
  }
}
