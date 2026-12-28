-- Roles demo_api and demo_worker are created by scripts/migrate.js before this file runs.
--   demo_api     tenant-facing. Row-level security limits it to app.tenant_id.
--   demo_worker  internal. One batch mixes tenants, so it bypasses row-level security;
--                the (tenant_id, payment_id) foreign keys stop rows crossing tenants.

create table tenants (
  id                 uuid primary key,
  slug               text not null unique,
  name               text not null,
  api_key_hash       bytea not null unique,
  webhook_secret     text not null,
  rate_limit_per_sec int not null check (rate_limit_per_sec > 0),
  active             boolean not null default true,
  created_at         timestamptz not null default now()
);

create table plans (
  tenant_id     uuid not null references tenants,
  id            text not null,
  name          text not null,
  amount_minor  bigint not null check (amount_minor > 0),
  currency      char(3) not null,
  interval_days int not null check (interval_days > 0),
  primary key (tenant_id, id)
);

create table rule_sets (
  tenant_id  uuid not null references tenants,
  version    int not null,
  rules      jsonb not null check (jsonb_typeof(rules) = 'array'),
  active     boolean not null default false,
  created_at timestamptz not null default now(),
  primary key (tenant_id, version)
);
create unique index rule_sets_one_active on rule_sets (tenant_id) where active;

-- The hottest table, so it has one index only. The API derives id from the tenant and the
-- idempotency key, which makes the primary key reject duplicates without a second index.
-- Status is not indexed, and fillfactor leaves room, so status updates stay in place (HOT).
-- There is no foreign key to plans: locking the same few plan rows from every insert is a
-- known contention point. The intake worker validates the plan instead.
create table payments (
  tenant_id       uuid not null,
  id              uuid not null,
  idempotency_key text not null,
  request_hash    bytea not null,
  plan_id         text not null,
  customer_name   text not null,
  customer_email  text not null,
  amount_minor    bigint not null check (amount_minor > 0),
  currency        char(3) not null,
  status          text not null default 'RECEIVED'
                  check (status in ('RECEIVED', 'PENDING', 'SUCCESS', 'FAILED')),
  failure_reason  text,
  received_at     timestamptz not null,
  updated_at      timestamptz not null default now(),
  primary key (tenant_id, id)
) with (fillfactor = 80, autovacuum_vacuum_scale_factor = 0.02);

-- Only payments waiting for a webhook. Keeps the recheck scan small and payments unindexed.
create table pending_checks (
  tenant_id     uuid not null,
  payment_id    uuid not null,
  attempts      int not null default 0,
  next_check_at timestamptz not null,
  primary key (tenant_id, payment_id),
  foreign key (tenant_id, payment_id) references payments (tenant_id, id)
);
create index pending_checks_due on pending_checks (next_check_at);

-- Events the rules must not apply by themselves, such as a success after a failure.
create table payment_reviews (
  id         bigint generated always as identity primary key,
  tenant_id  uuid not null,
  payment_id uuid not null,
  reason     text not null,
  event      jsonb not null,
  created_at timestamptz not null default now(),
  unique (tenant_id, payment_id, reason),
  foreign key (tenant_id, payment_id) references payments (tenant_id, id)
);

-- One subscription and one invoice per payment, enforced by the primary keys.
create table subscriptions (
  tenant_id      uuid not null,
  payment_id     uuid not null,
  plan_id        text not null,
  customer_email text not null,
  starts_at      timestamptz not null,
  ends_at        timestamptz not null check (ends_at > starts_at),
  primary key (tenant_id, payment_id),
  foreign key (tenant_id, payment_id) references payments (tenant_id, id)
);

create table invoice_counters (
  tenant_id uuid primary key references tenants,
  last_no   bigint not null default 0
);

create table invoices (
  tenant_id    uuid not null,
  payment_id   uuid not null,
  invoice_no   bigint not null,
  amount_minor bigint not null,
  currency     char(3) not null,
  issued_at    timestamptz not null default now(),
  primary key (tenant_id, payment_id),
  unique (tenant_id, invoice_no),
  foreign key (tenant_id, payment_id) references payments (tenant_id, id)
);

create table emails_sent (
  tenant_id  uuid not null,
  payment_id uuid not null,
  template   text not null,
  sent_at    timestamptz not null default now(),
  primary key (tenant_id, payment_id, template),
  foreign key (tenant_id, payment_id) references payments (tenant_id, id)
);

-- Written in the same transaction as the change that causes the job. The relay deletes a row
-- once RabbitMQ confirms it, so the table stays small but churns: vacuum it often.
create table outbox (
  id         bigint generated always as identity primary key,
  tenant_id  uuid not null,
  payment_id uuid not null,
  job        text not null,
  payload    jsonb not null default '{}',
  created_at timestamptz not null default now()
) with (autovacuum_vacuum_scale_factor = 0, autovacuum_vacuum_threshold = 5000);

-- Row-level security. No tenant set means no rows.
create function current_tenant() returns uuid
language sql stable
as $$ select nullif(current_setting('app.tenant_id', true), '')::uuid $$;

do $$
declare t text;
begin
  foreach t in array array['plans', 'rule_sets', 'payments', 'pending_checks', 'payment_reviews',
    'subscriptions', 'invoice_counters', 'invoices', 'emails_sent', 'outbox']
  loop
    execute format('alter table %I enable row level security', t);
    execute format('create policy tenant_isolation on %I using (tenant_id = (select current_tenant()))', t);
  end loop;
end $$;
alter table tenants enable row level security;
create policy tenant_isolation on tenants using (id = (select current_tenant()));

-- The API knows only the key when a request arrives, so this one lookup runs as the owner.
create function tenant_by_api_key(key_hash bytea)
returns table (id uuid, slug text, rate_limit_per_sec int)
language sql stable security definer set search_path = pg_catalog, public
as $$ select t.id, t.slug, t.rate_limit_per_sec from public.tenants t
      where t.api_key_hash = key_hash and t.active $$;
revoke all on function tenant_by_api_key(bytea) from public;
grant execute on function tenant_by_api_key(bytea) to demo_api;

grant usage on schema public to demo_api, demo_worker;
grant select on tenants, plans, rule_sets, payments, subscriptions, invoices to demo_api;
grant select on tenants, plans, rule_sets to demo_worker;
grant select, insert, update on payments, subscriptions, invoice_counters, invoices, emails_sent,
  payment_reviews to demo_worker;
grant select, insert, update, delete on pending_checks, outbox to demo_worker;
