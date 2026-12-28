-- An email is reserved before it is sent and marked as sent afterwards. A row left on "sending"
-- belongs to a worker that died, and nobody knows whether that email went out.
alter table emails_sent
  add column status text not null default 'sent' check (status in ('sending', 'sent')),
  add column claimed_at timestamptz not null default now();
grant delete on emails_sent to demo_worker;
