# demo

A proof of concept for multi-tenant payment processing with Node.js, Kafka, RabbitMQ and Postgres. It is not production code.

It accepts payment requests in bursts, charges them through a simulated gateway, and then follows each tenant's rules: activate a subscription and email the invoice, report a failure, or wait for the gateway's webhook.

## Run it

You need Docker and Node.js 22.22 or newer.

```bash
npm install
npm run setup
```

`setup` creates `.env`, starts the services, applies the schema, creates the topics and queues, adds the sample tenants, checks every service and starts the app. It is safe to run again.

Send a payment:

```bash
curl -X POST http://127.0.0.1:4100/v1/payments \
  -H "content-type: application/json" \
  -H "x-api-key: local-alpha-key" \
  -H "idempotency-key: order-1001" \
  -d '{"planId":"pro","customer":{"name":"Asha Rao","email":"success@example.test"}}'
```

The answer is `202` with a payment ID. Then open the test inbox for the invoice, or read the payment with `GET /v1/payments/<id>` and `GET /v1/payments/<id>/invoice`.

The part of the email address before the `@` chooses what the simulated gateway does: `success`, `fail`, `pending`, `pending-fail` or `silent` (stays pending and never sends a webhook). Any other address gives a fixed mix: about 80% succeed, 10% fail and 10% start as pending.

| Command | What it does |
|---|---|
| `npm run check` | Checks all four services |
| `npm test` | Runs all tests. The app must be running |
| `npm run app` | Rebuilds and restarts the app after a code change |
| `npm run load -- --count=100000` | Sends a burst, waits, then checks that nothing was lost or done twice |
| `npm run crash-test -- --count=100000` | The same, while killing the app and restarting every service |
| `npm run rules -- alpha rules.json` | Checks and activates new rules for a tenant |
| `npm run replay` | Puts dead jobs and messages back where they came from. Run it after fixing the cause |
| `npm run down` | Stops the containers and keeps the data |
| `npm run reset` | Stops the containers and **deletes the data** |

| Service | Address | Login |
|---|---|---|
| Dashboard | http://127.0.0.1:4101 | None |
| API | http://127.0.0.1:4100 | `x-api-key` header |
| RabbitMQ console | http://127.0.0.1:15682 | `RABBITMQ_USER` and `RABBITMQ_PASSWORD` in `.env` |
| Test inbox | http://127.0.0.1:8035 | None |
| Postgres | 127.0.0.1:5442 | `POSTGRES_ADMIN_*` in `.env` |
| Kafka | 127.0.0.1:9192 | None |

The test inbox catches every email. Nothing is sent to a real address.

Before a large load test, start the app with `APP_SMTP_HOST=simulator`, `APP_SMTP_PORT=4125` and `APP_MAIL_API_URL=http://simulator:4102`. Emails then go to a mail server that only counts them, because the inbox is slow and keeps only the last 20,000. Run `npm run app` without them before `npm test`.

## Where things are

| Path | Contents |
|---|---|
| `src/main.js` | Entry point. Starts the roles named in `ROLES` |
| `src/roles/` | The API and each worker |
| `src/services/` | Postgres, Kafka, RabbitMQ and the payment gateway. `topology.js` lists every topic and queue |
| `src/domain/` | The rule engine, message checks, tenants, payment IDs and money |
| `src/invoices/` | Reads invoices and draws the PDFs |
| `src/dashboard/` | The dashboard page and its numbers |
| `src/shared/` | Settings, logging, errors and batching |
| `db/migrations/` | The schema. Add new files; never change one that has been applied |
| `scripts/` | Setup steps and the health check |
| `sim/simulator.js` | The fake payment gateway, and a mail server that only counts |
| `tests/` | Tests |
| `evidence/` | Output of the load and crash tests |
| `decisions.md` | What was decided and why |

## How the parts are used

- **Kafka** holds facts: a payment was requested, or its status changed. Messages with the same payment ID stay in order.
- **RabbitMQ** holds jobs: charge, activate, create an invoice, send an email. A failed job waits in a retry queue and returns. A job that cannot succeed goes to its `.dead` queue.
- **Postgres** holds the final record. Its keys allow only one subscription and one invoice per payment.

## Tenant isolation

- The API role can read only the rows of the tenant set for that transaction. With no tenant set, it sees nothing.
- Workers handle several tenants in one batch, so they are not limited this way. Foreign keys stop a subscription or invoice from pointing at another tenant's payment.

## Measured results

Everything ran on one laptop (Intel Core i5-1240P, 16 threads, 7.6 GB for Docker), including the load generator, a simulated gateway and a mail server that only counts. Times are seconds from the first request.

| | 1 lakh | 1 lakh with crashes | 10 lakh |
|---|---|---|---|
| All requests accepted | 13.4 | 20.1 | 137.1 |
| All payments charged | 19.3 | 51.1 | 202.2 |
| All invoices created | 30.1 | 61.5 | 210.1 |
| All emails sent | 67.5 | 98.8 | 712.9 |
| Slowest 1% of requests took at least | 0.77 | 4.4 | 0.75 |
| Payments lost | 0 | 0 | 0 |
| Emails sent more than once | 0 | 72 of 102,056 | 0 |

- **Load:** requests arrive over 3,000 reused connections, not one connection each.
- **Crashes:** the API is killed once and the workers and mailer twice, and Kafka, RabbitMQ and Postgres are restarted, all during the run.
- **Emails finish last on purpose.** They give way to payments when the CPUs are busy. More mailers make them faster while CPUs are free.
- **Smallest setup tested:** the whole app in one process with 1 CPU and 512 MB handled 30,000 payments. Kafka, RabbitMQ and Postgres need their own memory.
- **Disk:** about 4 GB of data for 10 lakh payments.

The full output is in `evidence/`. Running on several machines has not been tested.

## Rules

Rules are JSON, stored per tenant with a version number. Conditions can use `status`, `source`, `planId`, `amountMinor` and `currency` with `eq`, `ne`, `gt`, `gte`, `lt`, `lte` and `in`. Actions are `subscription.activate` and `email.send`.

```json
[
  { "name": "activate on success", "when": { "status": "SUCCESS" }, "then": [{ "job": "subscription.activate" }] },
  { "name": "warn about large failures", "when": { "status": "FAILED", "amountMinor": { "gte": 100000 } },
    "then": [{ "job": "email.send", "template": "payment-failed" }] }
]
```

## Scaling

| Setting | Effect |
|---|---|
| `API_PROCESSES`, `WORKER_PROCESSES`, `MAILER_PROCESSES` | Processes per container. `auto` uses one per CPU, limited by memory |
| `--scale worker=3` | More worker containers, on one machine |
| `ROLES` | Which roles a process runs, for example only `emails` |
| `APP_HEAP_MB` | Memory for JavaScript objects per process. Default 256 |
| `KAFKA_PARTITIONS` | The most intake or rule workers that can run at once. Default 24. Applies when the topics are created |

`ROLES=all PROCESSES=1` runs everything in one process, for a small machine.

## Known limits

- One Kafka broker, one RabbitMQ node and one Postgres server. They survive a crash or restart, not a lost disk. Kafka confirms a message before it is on the disk, so a power cut can lose the last few. Production needs replicas of each.
- After a crash, the email worker asks the mail server whether it already has an email before sending it again. This needs a mail provider that can look up a message by its ID. Without that, those few emails wait and are not sent, so that nobody gets one twice.
- Emails that a dead worker left behind take about 60 to 90 seconds to be settled.
- `npm run replay` sets a message aside again if its payment does not exist.
- After a worker crash, its share of the payments waits about 10 seconds until another worker takes over.
- The rate limit is split evenly between the API processes of one container. A client on a single connection gets one process's share. With several containers, divide the tenant's limit by their number.
- Invoice PDFs use a built-in font that covers Western European letters only. Names in Hindi or Telugu need a bundled font.
- The dashboard has no login. Keep it on a private address.
- The mail connection has no login or TLS yet.
