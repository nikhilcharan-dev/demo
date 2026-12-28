import { config } from '../shared/config.js';
import { transaction } from '../services/db.js';
import { consumeBatches } from '../services/kafka.js';
import { log } from '../shared/log.js';
import { compileRules, transition } from '../domain/rules.js';
import { isPaymentStatus } from '../domain/schemas.js';
import { TOPICS } from '../services/topology.js';

const RULES_FRESH_MS = 5_000;

const LOCK = {
  name: 'rules-lock',
  text: `select p.tenant_id, p.id, p.status, p.plan_id, p.amount_minor, p.currency
    from payments p join (select distinct * from unnest($1::uuid[], $2::uuid[]) as t(tenant_id, id)) wanted using (tenant_id, id)
    order by p.tenant_id, p.id for update of p`,
};
const UPDATE = {
  name: 'rules-update',
  text: `update payments p set status = i.status, failure_reason = i.reason, updated_at = now()
    from unnest($1::uuid[], $2::uuid[], $3::text[], $4::text[]) as i(tenant_id, id, status, reason)
    where p.tenant_id = i.tenant_id and p.id = i.id`,
};
const WAIT = {
  name: 'rules-wait',
  text: `insert into pending_checks (tenant_id, payment_id, next_check_at)
    select tenant_id, id, now() + make_interval(secs => $3)
    from unnest($1::uuid[], $2::uuid[]) as t(tenant_id, id) on conflict do nothing`,
};
const STOP_WAITING = {
  name: 'rules-stop-waiting',
  text: `delete from pending_checks c using unnest($1::uuid[], $2::uuid[]) as t(tenant_id, id)
    where c.tenant_id = t.tenant_id and c.payment_id = t.id`,
};
const REVIEW = {
  name: 'rules-review',
  text: `insert into payment_reviews (tenant_id, payment_id, reason, event)
    select * from unnest($1::uuid[], $2::uuid[], $3::text[], $4::jsonb[])
    on conflict do nothing`,
};
const QUEUE = {
  name: 'rules-queue',
  text: 'insert into outbox (job, items) select * from unnest($1::text[], $2::jsonb[])',
};

export function createRuleCache(pool) {
  const cache = new Map();
  return async (tenantIds) => {
    const now = Date.now();
    const stale = tenantIds.filter((id) => !(cache.get(id)?.expires > now));
    if (stale.length > 0) {
      const { rows } = await pool.query('select tenant_id, rules from rule_sets where active and tenant_id = any($1)', [stale]);
      const found = new Map(rows.map((row) => [row.tenant_id, row.rules]));
      for (const id of stale) {
        // One tenant's broken rules must not stop the others, so keep its last working set.
        let evaluate = cache.get(id)?.evaluate;
        try {
          if (found.has(id)) evaluate = compileRules(found.get(id));
        } catch (error) {
          log.error({ tenantId: id, error: error.message }, 'invalid rules');
        }
        cache.set(id, { evaluate, expires: now + RULES_FRESH_MS });
      }
    }
    return (id) => cache.get(id)?.evaluate;
  };
}

/** Applies status events. Status, follow-up jobs and pending checks change in one transaction. */
export async function applyEvents(pool, loadRules, events) {
  const rulesFor = await loadRules([...new Set(events.map((event) => event.tenantId))]);
  const ids = (rows) => [rows.map((row) => row.tenant_id), rows.map((row) => row.id)];

  return transaction(pool, async (client) => {
    const { rows } = await client.query({ ...LOCK, values: [events.map((e) => e.tenantId), events.map((e) => e.paymentId)] });
    const payments = new Map(rows.map((row) => [`${row.tenant_id}/${row.id}`, { ...row, before: row.status }]));
    const rejected = [];
    const reviews = [];
    const jobs = new Map();

    for (const event of events) {
      const payment = payments.get(`${event.tenantId}/${event.paymentId}`);
      if (!payment) {
        rejected.push({ item: event, error: new Error('unknown payment') });
        continue;
      }
      const action = transition(payment.status, event.status);
      if (action === 'review') reviews.push({ ...payment, event, why: 'success after failure' });
      if (action !== 'apply') continue;
      payment.status = event.status;
      payment.reason = event.status === 'FAILED' ? (event.reason ?? 'declined') : null;
      const evaluate = rulesFor(event.tenantId);
      if (!evaluate) {
        // The money has moved, so keep the status and let a person do the follow-up.
        reviews.push({ ...payment, event, why: 'tenant has no valid rules' });
        continue;
      }
      const facts = {
        status: event.status, source: event.source, planId: payment.plan_id,
        amountMinor: Number(payment.amount_minor), currency: payment.currency,
      };
      for (const { job, ...options } of evaluate(facts)) {
        if (!jobs.has(job)) jobs.set(job, []);
        jobs.get(job).push({ tenantId: event.tenantId, paymentId: event.paymentId, ...options });
      }
    }

    const changed = [...payments.values()].filter((payment) => payment.status !== payment.before);
    const waiting = changed.filter((payment) => payment.status === 'PENDING');
    const settled = changed.filter((payment) => payment.before === 'PENDING');
    if (changed.length > 0) {
      await client.query({ ...UPDATE, values: [...ids(changed), changed.map((p) => p.status), changed.map((p) => p.reason)] });
    }
    if (waiting.length > 0) await client.query({ ...WAIT, values: [...ids(waiting), config.pendingRecheckSeconds] });
    if (settled.length > 0) await client.query({ ...STOP_WAITING, values: ids(settled) });
    if (reviews.length > 0) await client.query({ ...REVIEW, values: [...ids(reviews), reviews.map((r) => r.why), reviews.map((r) => JSON.stringify(r.event))] });
    if (jobs.size > 0) await client.query({ ...QUEUE, values: [[...jobs.keys()], [...jobs.values()].map((items) => JSON.stringify(items))] });
    return rejected;
  });
}

export function runRules({ pool, producer, signal }) {
  const loadRules = createRuleCache(pool);
  return consumeBatches({
    topic: TOPICS.status,
    group: 'rules',
    isValid: isPaymentStatus,
    handle: (events) => applyEvents(pool, loadRules, events),
    producer,
    signal,
  });
}
