import { Consumer, stringDeserializers } from '@platformatic/kafka';
import { config } from '../shared/config.js';
import { JOBS, TOPICS } from '../services/topology.js';

const COUNTS = `
  select t.slug,
    coalesce(p.received, 0)::int as received, coalesce(p.pending, 0)::int as pending,
    coalesce(p.success, 0)::int as success, coalesce(p.failed, 0)::int as failed,
    (select count(*) from subscriptions s where s.tenant_id = t.id)::int as subscriptions,
    (select count(*) from invoices i where i.tenant_id = t.id)::int as invoices,
    coalesce(e.invoice, 0)::int as "invoiceEmails", coalesce(e.total, 0)::int as emails,
    (select count(*) from payment_reviews r where r.tenant_id = t.id)::int as reviews
  from tenants t
  left join (
    select tenant_id, count(*) filter (where status = 'RECEIVED') as received,
      count(*) filter (where status = 'PENDING') as pending,
      count(*) filter (where status = 'SUCCESS') as success,
      count(*) filter (where status = 'FAILED') as failed
    from payments group by tenant_id
  ) p on p.tenant_id = t.id
  left join (
    select tenant_id, count(*) as total, count(*) filter (where template = 'invoice') as invoice
    from emails_sent where status = 'sent' group by tenant_id
  ) e on e.tenant_id = t.id
  order by t.slug`;

export function createStats({ pool, rabbit }) {
  // These never join their groups: they only read how far each group has got.
  const reader = (groupId) => new Consumer({
    clientId: 'demo-stats', groupId, bootstrapBrokers: config.kafka.brokers, deserializers: stringDeserializers,
  });
  const intake = reader('intake');
  const replay = reader('replay');

  async function backlog(consumer, topic) {
    const partitions = Array.from({ length: config.kafka.partitions }, (_, i) => i);
    const [ends, starts, committed] = await Promise.all([
      consumer.listOffsets({ topics: [topic], timestamp: -1n }),
      consumer.listOffsets({ topics: [topic], timestamp: -2n }),
      consumer.listCommittedOffsets({ topics: [{ topic, partitions }] }),
    ]);
    const done = committed.get(topic) ?? [];
    return ends.get(topic).reduce((sum, end, i) => {
      const from = done[i] !== undefined && done[i] >= 0n ? done[i] : starts.get(topic)[i];
      return sum + Number(end - from);
    }, 0);
  }

  async function deadJobs() {
    const channel = await rabbit();
    const queues = await Promise.all(JOBS.map((job) => channel.checkQueue(`${job}.dead`)));
    return queues.reduce((sum, queue) => sum + queue.messageCount, 0);
  }

  return {
    async read() {
      const [{ rows }, queued, deadMessages, dead] = await Promise.all([
        pool.query(COUNTS), backlog(intake, TOPICS.requested), backlog(replay, TOPICS.dead), deadJobs(),
      ]);
      return { at: Date.now(), queued, dead: dead + deadMessages, tenants: rows };
    },
    close: () => Promise.all([intake.close(true), replay.close(true)]),
  };
}
