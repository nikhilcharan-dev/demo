import { transaction } from '../services/db.js';
import { missingFrom } from '../services/missing.js';
import { consumeJobs } from '../services/rabbit.js';

// Locking the counter first makes the next statement see every number already used, so numbers
// have no gaps and no repeats.
const LOCK = {
  name: 'invoices-lock',
  text: 'select 1 from invoice_counters where tenant_id = any($1::uuid[]) order by tenant_id for update',
};
const ADD_COUNTERS = {
  name: 'invoices-add-counters',
  text: 'insert into invoice_counters (tenant_id) select unnest($1::uuid[]) order by 1 on conflict do nothing',
};
// "lateral ... limit 1" makes Postgres look up each payment by its full key. With plain joins and
// the empty statistics of a new table, it scanned every subscription of the tenant per invoice.
const CREATE = {
  name: 'invoices-create',
  text: `
    with fresh as (
      select s.tenant_id, s.payment_id, p.amount_minor, p.currency,
        c.last_no + row_number() over (partition by s.tenant_id order by s.payment_id) as invoice_no
      from (select distinct * from unnest($1::uuid[], $2::uuid[]) as t(tenant_id, payment_id)) t
      cross join lateral (
        select * from subscriptions where tenant_id = t.tenant_id and payment_id = t.payment_id limit 1) s
      cross join lateral (
        select * from payments where tenant_id = t.tenant_id and id = t.payment_id limit 1) p
      left join lateral (
        select payment_id from invoices where tenant_id = t.tenant_id and payment_id = t.payment_id limit 1) i on true
      join invoice_counters c on c.tenant_id = t.tenant_id
      where i.payment_id is null
    ),
    added as (
      insert into invoices (tenant_id, payment_id, invoice_no, amount_minor, currency)
      select tenant_id, payment_id, invoice_no, amount_minor, currency from fresh
      returning tenant_id, payment_id, invoice_no
    ),
    counted as (
      update invoice_counters c set last_no = latest.no
      from (select tenant_id, max(invoice_no) as no from added group by tenant_id) latest
      where c.tenant_id = latest.tenant_id
    )
    insert into outbox (job, items)
    select 'email.send', jsonb_agg(jsonb_build_object('tenantId', tenant_id, 'paymentId', payment_id, 'template', 'invoice'))
    from added having count(*) > 0`,
};

export async function createInvoices(pool, items) {
  const tenantIds = items.map((item) => item.tenantId);
  const tenants = [...new Set(tenantIds)];
  await transaction(pool, async (client) => {
    const { rowCount } = await client.query({ ...LOCK, values: [tenants] });
    if (rowCount < tenants.length) {
      await client.query({ ...ADD_COUNTERS, values: [tenants] });
      await client.query({ ...LOCK, values: [tenants] });
    }
    await client.query({ ...CREATE, values: [tenantIds, items.map((item) => item.paymentId)] });
  });
  return missingFrom(pool, 'invoices', items);
}

export const runInvoices = ({ pool, signal }) => consumeJobs({
  job: 'invoice.create',
  prefetch: 50,
  mergeUpTo: 2000,
  signal,
  handle: (items) => createInvoices(pool, items),
});
