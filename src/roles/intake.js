import { consumeBatches } from '../services/kafka.js';
import { isPaymentRequested } from '../domain/schemas.js';
import { TOPICS } from '../services/topology.js';

const INPUT = `
  select * from unnest($1::uuid[], $2::uuid[], $3::text[], $4::bytea[], $5::text[], $6::text[], $7::text[],
    $8::bigint[], $9::text[], $10::timestamptz[], $11::text[])
  as input(tenant_id, id, idempotency_key, request_hash, plan_id, customer_name, customer_email,
    amount_minor, currency, received_at, tenant_slug)`;

// The payments and their charge jobs are stored by one statement, so neither exists alone.
const STORE = {
  name: 'intake-store',
  text: `
    with input as (${INPUT}),
    added as (
      insert into payments (tenant_id, id, idempotency_key, request_hash, plan_id, customer_name,
        customer_email, amount_minor, currency, received_at)
      select tenant_id, id, idempotency_key, request_hash, plan_id, customer_name, customer_email,
        amount_minor, currency, received_at
      from input order by tenant_id, id
      on conflict do nothing
      returning tenant_id, id, customer_email, amount_minor, currency
    ),
    queued as (
      insert into outbox (job, items)
      select 'payment.charge', jsonb_agg(jsonb_build_object('tenantId', added.tenant_id,
        'tenantSlug', slugs.tenant_slug, 'paymentId', added.id, 'email', customer_email,
        'amountMinor', amount_minor, 'currency', currency))
      from added join (select distinct tenant_id, tenant_slug from input) slugs using (tenant_id)
      having count(*) > 0
    )
    select count(*)::int as added from added`,
};

// Same key, different request: the first one stands, and a person can see the second.
const CONFLICTS = {
  name: 'intake-conflicts',
  text: `
    insert into payment_reviews (tenant_id, payment_id, reason, event)
    select distinct on (input.tenant_id, input.id) input.tenant_id, input.id, 'idempotency key reused',
      jsonb_build_object('planId', input.plan_id, 'email', input.customer_email)
    from (${INPUT}) input join payments p using (tenant_id, id)
    where p.request_hash <> input.request_hash
    on conflict do nothing`,
};

export async function storePayments(pool, messages) {
  const column = (read) => messages.map(read);
  const values = [
    column((m) => m.tenantId), column((m) => m.paymentId), column((m) => m.idempotencyKey),
    column((m) => Buffer.from(m.requestHash, 'hex')), column((m) => m.planId), column((m) => m.name),
    column((m) => m.email), column((m) => m.amountMinor), column((m) => m.currency),
    column((m) => m.receivedAt), column((m) => m.tenantSlug),
  ];
  const { rows: [{ added }] } = await pool.query({ ...STORE, values });
  if (added < messages.length) await pool.query({ ...CONFLICTS, values });
}

export const runIntake = ({ pool, producer, signal }) => consumeBatches({
  topic: TOPICS.requested,
  group: 'intake',
  isValid: isPaymentRequested,
  handle: (messages) => storePayments(pool, messages),
  producer,
  signal,
});
