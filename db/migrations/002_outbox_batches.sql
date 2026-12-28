-- One outbox row now carries a whole batch of jobs. At 500 payments per batch this writes 500
-- times fewer rows to the busiest part of the system.
drop table outbox;
create table outbox (
  id         bigint generated always as identity primary key,
  job        text not null,
  items      jsonb not null check (jsonb_typeof(items) = 'array'),
  created_at timestamptz not null default now()
) with (autovacuum_vacuum_scale_factor = 0, autovacuum_vacuum_threshold = 1000);
alter table outbox enable row level security;
grant select, insert, update, delete on outbox to demo_worker;

-- A webhook identifies its tenant by the URL, before any tenant is set.
create function webhook_tenant(tenant_slug text)
returns table (id uuid, webhook_secret text)
language sql stable security definer set search_path = pg_catalog, public
as $$ select t.id, t.webhook_secret from public.tenants t where t.slug = tenant_slug and t.active $$;
revoke all on function webhook_tenant(text) from public;
grant execute on function webhook_tenant(text) to demo_api;
