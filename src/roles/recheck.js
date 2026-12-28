import { setTimeout as sleep } from 'node:timers/promises';
import { config } from '../shared/config.js';
import { createGateway, settle } from '../services/gateway.js';
import { retryTransient } from '../shared/errors.js';
import { log } from '../shared/log.js';
import { TOPICS } from '../services/topology.js';

// The next check time is stored before asking, so parallel workers never ask about the same one.
// The wait doubles each time, up to an hour.
const TAKE = {
  name: 'recheck-take',
  text: `
    with due as (
      select tenant_id, payment_id from pending_checks where next_check_at <= now()
      order by next_check_at limit 200 for update skip locked
    )
    update pending_checks c set attempts = attempts + 1,
      next_check_at = now() + least(interval '1 hour', make_interval(secs => $1 * power(2, least(attempts, 10))))
    from due where c.tenant_id = due.tenant_id and c.payment_id = due.payment_id
    returning c.tenant_id as "tenantId", c.payment_id as "paymentId", c.attempts`,
};
// Still pending after this many checks, a person should ask the gateway.
const REVIEW_AFTER = 8;
const REVIEW = {
  name: 'recheck-review',
  text: `insert into payment_reviews (tenant_id, payment_id, reason, event)
    select a, b, 'pending too long', '{}' from unnest($1::uuid[], $2::uuid[]) as t(a, b) on conflict do nothing`,
};

/** Covers webhooks that never arrive: asks the gateway about payments that stay pending. */
export async function runRecheck({ pool, producer, signal }) {
  const gateway = createGateway();
  try {
    while (!signal.aborted) {
      const { rows } = await retryTransient(() => pool.query({ ...TAKE, values: [config.pendingRecheckSeconds] }), signal, 'recheck');
      const { done, failures } = await settle(rows, (row) => gateway.find(row.paymentId));
      if (failures.length > 0) log.warn({ count: failures.length, error: failures[0].error.message }, 'recheck failed, will ask again');
      const settled = done.filter(({ value }) => value.status !== 'PENDING');
      if (settled.length > 0) {
        await retryTransient(() => producer.send(TOPICS.status, settled.map(({ item: { tenantId, paymentId }, value }) => ({
          key: paymentId, value: { tenantId, paymentId, source: 'recheck', ...value },
        }))), signal, 'recheck');
      }
      // Not only at exactly REVIEW_AFTER: a crash after TAKE would skip that one check for good.
      const answered = new Set(settled.map(({ item }) => item));
      const stuck = rows.filter((row) => row.attempts >= REVIEW_AFTER && !answered.has(row));
      if (stuck.length > 0) {
        await retryTransient(() => pool.query({ ...REVIEW, values: [stuck.map((r) => r.tenantId), stuck.map((r) => r.paymentId)] }), signal, 'recheck');
      }
      if (rows.length < 200) await sleep(1000, null, { signal }).catch(() => {});
    }
  } finally {
    await gateway.close();
  }
}
