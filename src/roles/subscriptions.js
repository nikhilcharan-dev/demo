import { consumeJobs } from '../services/rabbit.js';
import { missingFrom } from '../services/missing.js';

// A repeated job inserts nothing, so it queues no second invoice either.
const ACTIVATE = {
  name: 'subscriptions-activate',
  text: `
    with added as (
      insert into subscriptions (tenant_id, payment_id, plan_id, customer_email, starts_at, ends_at)
      select p.tenant_id, p.id, p.plan_id, p.customer_email, now(), now() + make_interval(days => pl.interval_days)
      from unnest($1::uuid[], $2::uuid[]) as t(tenant_id, id)
      cross join lateral (select * from payments where tenant_id = t.tenant_id and id = t.id limit 1) p
      join plans pl on pl.tenant_id = p.tenant_id and pl.id = p.plan_id
      where p.status = 'SUCCESS'
      order by p.tenant_id, p.id
      on conflict do nothing
      returning tenant_id, payment_id
    )
    insert into outbox (job, items)
    select 'invoice.create', jsonb_agg(jsonb_build_object('tenantId', tenant_id, 'paymentId', payment_id))
    from added having count(*) > 0`,
};

export async function activate(pool, items) {
  await pool.query({ ...ACTIVATE, values: [items.map((i) => i.tenantId), items.map((i) => i.paymentId)] });
  return missingFrom(pool, 'subscriptions', items);
}

export const runSubscriptions = ({ pool, signal }) => consumeJobs({
  job: 'subscription.activate',
  prefetch: 50,
  mergeUpTo: 2000,
  signal,
  handle: (items) => activate(pool, items),
});
