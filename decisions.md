# Decision log

| Date | Decision | Reason | Confidence |
|---|---|---|---|
| 2026-12-28 | Plain JavaScript, no TypeScript | Requested. No build step. Messages are checked with JSON Schema where they enter | High |
| 2026-12-28 | Fastify for HTTP | About 35,500 requests/sec against 21,800 for Express and 37,600 for plain Node (one process, 200 connections, 3 runs) | High |
| 2026-12-28 | Own rule engine, compiled to functions | About 34 million checks/sec against 43,000 for `json-rules-engine` | High |
| 2026-12-28 | `@platformatic/kafka` as the Kafka client | KafkaJS has no active maintainer. Fastest of three clients measured, and pure JavaScript. Newer, so it stays behind one file | Medium |
| 2026-12-28 | Batch all Postgres work | About 19,500 full payments/sec at 500 per batch, about 650 one at a time (4 CPUs, 1.5 GB) | High |
| 2026-12-28 | Payment ID derived from tenant and idempotency key | The primary key rejects duplicates, so the busiest table needs only one index | High |
| 2026-12-28 | Workers bypass row-level security, the API does not | One worker batch mixes tenants. Foreign keys on `(tenant_id, payment_id)` still stop rows crossing tenants | Medium |
| 2026-12-28 | Kafka 3.9.1, one broker locally | Version tested with the client. One broker survives a restart, not a lost disk. Production needs three | High |
| 2026-12-28 | One outbox row per batch of jobs, not per payment | Postgres is the first limit, and this writes up to 500 times fewer rows | High |
| 2026-12-28 | Invoice PDFs are drawn when needed, not stored | The invoice row never changes, so the same PDF can always be drawn again. Nothing large passes through Postgres or RabbitMQ | High |
| 2026-12-28 | 64 listening sockets per API process | A busy Node process accepts about one connection per event-loop turn, so in a cold burst of 3,000 connections some waited until the load ended. Slowest request: 1,884 ms with 1 socket, 585 ms with 64 | High |
| 2026-12-28 | Email runs in its own service with low CPU priority | Drawing PDFs and sending emails took most of a worker's time and delayed storing payments | High |
| 2026-12-28 | Subscriptions and invoices merge waiting messages | Invoice numbers without gaps need a lock per tenant, so fewer and larger transactions are faster | Medium |
| 2026-12-28 | A tenant with broken rules keeps its last working rules | One tenant's mistake must not stop the others. With no working rules, its events go to `payments.dead` | High |
| 2026-12-28 | Workers look up rows by their full key (`cross join lateral`) | With a new table's empty statistics, Postgres scanned all of a tenant's subscriptions for each invoice. One batch took 14.7 s | High |
| 2026-12-28 | Kafka session timeout of 10 s, not 60 s | After a worker dies, another takes over its payments that much sooner | Medium |
| 2026-12-28 | An outage uses up no job attempts | A gateway or mail outage is not the job's fault. Only a refusal counts towards the dead queue | High |
| 2026-12-28 | A tenant with no valid rules: keep the payment status and flag it for a person | Replaces the earlier decision to send these events to `payments.dead`. The money has already moved, so the status must be right | High |
| 2026-12-28 | The API checks the plan, not the intake worker | Corrects a comment in `001_schema.sql`, which cannot be edited once applied. If a plan is removed in between, the job fails visibly | High |
| 2026-12-28 | Requests must send their headers within 15 s and finish within 30 s | Half-sent requests stayed open for over 80 s. Node checks every 30 s, so they close after 30 to 60 s | High |
| 2026-12-28 | 256 MB of shared memory for Postgres | With Docker's default of 64 MB, a counting query failed during the 10 lakh run | High |
| 2026-12-28 | Reserve each email before sending, and ask the mail server after a crash | A worker that died between sending and recording made the next one send again: 72 of 102,056 emails in the first crash test. Now the mail server is asked first. If it cannot answer, the email waits | High |
