# Proof of Concept: demo, a multi-tenant payment pipeline

| | |
|---|---|
| **POC ID** | POC-001 |
| **Mode** | Full. There is more than one serious technical risk |
| **Status** | Final phase. Testing complete, waiting for the decision meeting |
| **Sponsor and decision maker** | Zero Client |
| **POC lead and team lead** | GANGADHAR |
| **Team** | JAMI SOLUTIONS: GANGADHAR (lead), G. Nikhil and D. Lova |
| **Start and end dates** | Build and tests: 2026-12-28, from the decision log, evidence files and commits |
| **Decision meeting** | 2026-12-30 (Wednesday) |
| **Document version** | 0.3, 2026-12-28 |

Text in square brackets that starts with "To fill" is left open on purpose, for the decision meeting.

# Part A: Plan

**This document was written after the build and the tests.** No plan was approved at Gate 1, and the sections below describe the plan in hindsight.

These checks were agreed before building:

1. Send 1 lakh requests, then 10 lakh.
2. Kill workers and restart Kafka and RabbitMQ during a run.
3. Compare the counts: every `202` answer has one payment, and every success has one subscription, one invoice and an email.

The load was part of that plan: a baseline burst of 1 lakh, then a target of 10 lakh. The other targets, stop thresholds and priorities in section 3 were set by the team after the first tests, from what the project has to guarantee. The sponsor confirms them at the decision meeting.

## 1. Problem and business objective

- **Problem:** When many customers pay at the same moment, doing all the work inside one API call is fragile. The gateway is slow, emails take time, and a crash can lose work.
- **Who is affected:** Businesses that sell subscriptions, called tenants here, and their customers. There are no real customers. The two tenants in the project are samples
- **Cost of the problem today:** Not measured, because no real business uses this yet. The loss this project prevents can be illustrated. If 1% of a 1 lakh burst is lost after customers pay for the sample Basic plan (INR 499), that is 1,000 customers who paid and got nothing: INR 4,99,000 to trace, refund or activate by hand, plus the support calls. The 1% is an assumption, not a measurement
- **Business objective:** None for now. The project is a technical demonstration of Node.js, Kafka, RabbitMQ and Postgres
- **Decision this POC informs:** Whether to accept the demonstration as complete

## 2. POC question and hypotheses

**POC question:** Can the pipeline accept 10 lakh payment requests in one burst, process every one, and keep its records correct when services fail during the run?

| ID | Hypothesis: we believe that... | If this is wrong, then... | Risk |
|---|---|---|---|
| H1 | the system can accept a burst of 10 lakh requests and process every one | payments are lost or refused at peak times, and the design does not fit | High |
| H2 | each successful payment leads to exactly one subscription, one invoice and one email, although messages can be delivered twice | customers are confused or billed wrongly, and the records cannot be trusted | High |
| H3 | killing workers and restarting Kafka and RabbitMQ during a burst loses no accepted payment | every outage needs manual repair | High |

## 3. Success criteria

The metrics and the two load sizes were agreed before the build. The stop thresholds and priorities were set after the first tests.

| ID | Hypothesis | Metric | Baseline | Target | Stop threshold | Priority |
|---|---|---|---|---|---|---|
| SC1 | H1 | Every `202` has one payment, at the baseline load | 1 lakh requests | 1 lakh accepted, none lost | Any payment lost | Must |
| SC2 | H1 | Every `202` has one payment, at the target load | 1 lakh requests | 10 lakh accepted, none lost | Any payment lost | Must |
| SC3 | H2 | Every success has one subscription and one invoice | 1 lakh requests | Exactly one of each, up to 10 lakh requests | Any missing or repeated | Must |
| SC4 | H2 | Every customer email is received once | 72 of 102,056 emails repeated in the first crash test | No email repeated or missing, also after crashes | Any repeated or missing | Must |
| SC5 | H3 | With workers killed and Kafka and RabbitMQ restarted mid-run, nothing accepted is lost | 1 lakh requests without crashes | 1 lakh accepted, none lost, one subscription and invoice each | Any payment lost | Must |

Speeds in this document are observations and are not scored. No cost criterion was set, because the project has no budget.

**Decision rule**

- **Go:** every Must passes and remaining risks are acceptable.
- **Conditional go:** every Must passes, with named conditions to close.
- **Pivot:** a Must fails or is inconclusive, and a specific alternative is worth a new timebox.
- **Stop:** a Must fails with no credible alternative, or the value no longer justifies the cost.

## 4. Scope

| In scope | Out of scope, on purpose |
|---|---|
| Accepting payment requests over HTTP in a burst | A real payment gateway. A simulator is used, so no money moves |
| Charging, status changes, subscriptions, invoices and emails | Real email delivery. A test inbox or a counting mail server is used |
| Pending payments finished by a signed webhook, or by asking the gateway again | Refunds, renewals and cancellations |
| Separate rules, plans, keys and invoice numbers per tenant | Screens for tenants to manage plans and rules |
| Recovery after killed processes and restarted services | Several servers, replicated services and loss of a disk |
| A live dashboard for operators | A login for the dashboard |

- **Constraints:** Node.js in plain JavaScript, Kafka, RabbitMQ and Postgres.
- **Assumptions we are not testing:** A real gateway honours idempotency keys and signs its webhooks as the simulator does.

## 5. Solution approach

### Options considered

One overall design was built. Building everything inside the API call was ruled out by the problem itself and was not tested. Alternatives were measured for four parts. The figures come from the [decision log](decisions.md); their raw output was not kept.

| Part | Chosen | Alternatives measured | Result |
|---|---|---|---|
| HTTP framework | Fastify | Express, plain Node.js | About 35,500 requests per second, against 21,800 and 37,600 |
| Rule engine | Own code, rules stored as JSON | `json-rules-engine` | About 34 million checks per second, against 43,000 |
| Kafka client | `@platformatic/kafka` | Two other clients | Fastest of the three. It is newer than the others, so confidence is medium |
| Postgres writes | Batches of 500 | One payment at a time | About 19,500 payments per second, against about 650 |

### Architecture

```mermaid
flowchart LR
    C[Client] -->|request| A[API]
    A -->|event| K[(Kafka)]
    K --> W[Intake worker]
    K --> R[Rule engine]
    W --> P[(Postgres and outbox)]
    R --> P
    P -->|jobs| Q[(RabbitMQ)]
    Q --> CH[Charge worker]
    Q --> S[Subscription and invoice workers]
    Q --> M[Email worker]
    S --> P
    CH -.-> G[Simulated gateway]
    CH -->|status| K
    G -.->|webhook| A
    M -.-> E[Test mail server]
```

Three ideas carry the design:

- The API answers `202` only after Kafka confirms the request.
- A status change and its follow-up jobs are saved in one database transaction.
- Work can be repeated after a crash. Database keys allow only one subscription and one invoice per payment.

| Component | Technology and version | Real or stubbed | Reason |
|---|---|---|---|
| API and workers | Node.js 24 in containers, Fastify 5.12.10 | Real | The code under test |
| Event log | Apache Kafka 3.9.1, one broker | Real, single node | Absorbs bursts and keeps order per payment |
| Job queues | RabbitMQ 4, one node | Real, single node | Retries and dead queues per job |
| Database | Postgres 17, one server | Real, single node | Final record |
| Payment gateway | `sim/simulator.js` | Stubbed | No real money or credentials in a POC |
| Mail server | Mailpit 1.35.1, or a counting server in the large runs | Stubbed | No email reaches a real person |

## 6. Test plan

| ID | Criterion | Test steps | Data and load | Expected result | Owner |
|---|---|---|---|---|---|
| T1 | SC1, SC3, SC4 | Send a burst, wait until it is processed, compare the counts | 1 lakh payments, 3,000 connections | Counts match, one email each | JAMI SOLUTIONS |
| T2 | SC2, SC3, SC4 | Same as T1 | 10 lakh payments, 3,000 connections | Counts match, one email each | JAMI SOLUTIONS |
| T3 | SC3, SC4, SC5 | Same as T1, while killing the workers, mailer and API and restarting Kafka, RabbitMQ and Postgres | 1 lakh payments, 3,000 connections | Counts match, one email each | JAMI SOLUTIONS |
| T4 | SC3, SC4 | Automated tests, including repeated requests, late and forged webhooks, bad data and access by another tenant | 57 tests on a clean database | All pass | JAMI SOLUTIONS |
| T5 | None, observation only | The same burst with less and more CPU and memory | 30,000 payments, 1,000 connections, six setups | All counts match | JAMI SOLUTIONS |

Killing the API and restarting Postgres went beyond the checks agreed before the build.

- **Measurement tools:** `scripts/load.js`, `scripts/crash-test.js`, the Node.js test runner, and counters in the simulator.
- **Repeat runs:** Each large test and each T5 setup is reported from one run. Results were not averaged.

## 7. Data and environment

| Item | Details |
|---|---|
| Dataset and source | Generated by `scripts/load.js`: numbered customers with `example.test` addresses, for two sample tenants |
| How it represents production | The mix of about 80% success, 10% failure and 10% pending is an assumption. Real traffic, gateway delays and failure rates will differ |
| Synthetic, anonymised or real | Synthetic |
| Environment | One laptop: Intel Core i5-1240P, 16 threads, 15.7 GB of memory, 7.6 GB for Docker. Isolated from production: yes |
| Load | Requests came over 3,000 reused connections, not one connection per customer |
| Access needed | None beyond Docker, Node.js and the public package registries |

**Ready to start when:**

This list was not used before the build. It shows the state at the end.

- [x] Environment is running and isolated from production
- [x] Everyone has the access they need
- [x] Data is loaded and checked
- [x] Baseline is measured: the 1 lakh run (T1)
- [x] One smoke test works end to end
- [ ] Spending alert is on: not needed, no cloud services were used

## 8. Security, privacy and compliance

| Check | Answer |
|---|---|
| Data classification | Synthetic test data. No formal classification was made |
| Personal, payment or health data involved? | No. Customers are invented and no card data exists |
| Rules that apply | None were assessed. A real gateway and real customers bring payment card and privacy rules into scope |
| Data sent to a third party or another country? | No. The gateway and mail server run on the same laptop |
| Where secrets are stored | In `.env`, which is not in the repository. `.env.example` holds sample values for the local containers only |
| Licences of tools and libraries checked? | Partly. The installed packages declare MIT, MIT-0, ISC, BSD-3-Clause or Apache-2.0. The licences of the service images were not checked |
| Security approval | Proposed as not required, because only synthetic data on one laptop was used. The sponsor confirms this at Gate 1 |

Controls that exist and are tested: API keys, signed webhooks with a time limit, input checks, and database rules that stop the API from reading another tenant's rows ([E4](evidence/tests.txt)). Workers are not limited to one tenant, because one batch mixes several.

## 9. Team, timeline and budget

Team: JAMI SOLUTIONS

| Role | Name | Commitment |
|---|---|---|
| Sponsor and decision maker | Zero Client | Decision meeting |
| POC lead and team lead | GANGADHAR | Not recorded |
| Team member | G. Nikhil | Not recorded |
| Team member | D. Lova | Not recorded |

| Milestone | Date | Done when |
|---|---|---|
| Plan approved | Did not happen before the build | Part A is signed |
| Environment ready | 2026-12-28 | Section 7 list is complete |
| Midpoint check | No record | Riskiest hypothesis has a first result |
| Testing complete | 2026-12-28 | Every criterion has a result |
| Decision meeting | 2026-12-30 | Section 15 is signed |

**Budget:** None was set and none was needed. The POC ran on one laptop with open source tools and no cloud service.

## 10. Risks and dependencies

R1, R2 and R4 to R6 matter only if the project is taken further, so they have no owner.

| ID | Risk or dependency | Likelihood | Impact | Response | Owner |
|---|---|---|---|---|---|
| R1 | A server or disk is lost. There is one copy of each service | Medium | High | Reduce: run replicated services and test the loss of a node | None |
| R2 | A power cut loses the last requests. Kafka confirms a message before it is on the disk | Low | High | Reduce: three Kafka brokers with replicated data | None |
| R3 | Customers get an email twice after a crash | Low | Low | Fixed: an email is reserved before sending, and the mail server is asked before a retry. A real mail provider must offer a lookup by message ID | GANGADHAR |
| R4 | A real gateway is slower, limits calls or behaves differently | High | High | Reduce: test against a gateway's sandbox | None |
| R5 | The mail provider's sending limit delays invoices | Medium | Medium | Reduce: agree the limit, and measure with a real provider | None |
| R6 | The Kafka client is young and less proven | Medium | Medium | Reduce: the API and workers use it through one file, so it can be replaced | None |
| R7 | POC code is used as the product | Medium | High | Avoid: treat it as a new decision and close section 14 first | GANGADHAR |

Likelihood and impact are the author's judgement.

## Plan approval: Gate 1

This gate was not held before the build. A signature here confirms after the fact that the criteria in section 3 are a fair way to judge this POC.

| Role | Name | Decision | Date |
|---|---|---|---|
| Sponsor | Zero Client | [To fill: Approved or Changes needed] | [To fill: date] |
| POC lead | GANGADHAR | [To fill: Approved or Changes needed] | [To fill: date] |
| Security, if required | Not named | Proposed as not required, see section 8 | |

---

# Part B: Report

## 11. What was built

- **Built:** An API, seven background workers including the rule engine, a separate email worker, a live dashboard, a gateway simulator, and load and crash tests. The code is in this repository, package version 0.1.0.
- **How to run it:** [README.md](README.md)
- **Demo:** Runs locally. Start it with the README, or open the [project page](index.html) for an explanation without running anything.

| Difference from the plan | Reason | Effect on the results |
|---|---|---|
| Emails were changed after the first crash test | 72 of 102,056 emails were sent twice | All large runs and tests in this document were repeated on the changed code, except the scaling runs (T5) |
| The crash test also killed the API and mailer and restarted Postgres | To cover every part | Makes the test harder than agreed |

The large runs and the automated tests (E1 to E4) all ran on the final code. The scaling runs (E5) are from before the email change.

## 12. Results

| Criterion | Priority | Target | Measured result | Status | Tests | Evidence |
|---|---|---|---|---|---|---|
| SC1 | Must | 1 lakh accepted, none lost | 100,000 accepted, 100,000 payments, all finished | Pass | T1 | [E1](evidence/load-100k.txt) |
| SC2 | Must | 10 lakh accepted, none lost | 1,000,000 accepted, 1,000,000 payments, all finished | Pass | T2 | [E2](evidence/load-10-lakh.txt) |
| SC3 | Must | Exactly one of each | Successes, subscriptions and invoices equal in every run: 87,973 (1 lakh), 879,928 (10 lakh) and 88,174 (with crashes) | Pass | T1, T2, T3, T4 | [E1](evidence/load-100k.txt), [E2](evidence/load-10-lakh.txt), [E3](evidence/crash-100k.txt), [E4](evidence/tests.txt) |
| SC4 | Must | No email repeated or missing | Received once each: 100,174 (1 lakh), 1,000,068 (10 lakh) and 100,024 (with crashes). None repeated | Pass | T1, T2, T3, T4 | [E1](evidence/load-100k.txt), [E2](evidence/load-10-lakh.txt), [E3](evidence/crash-100k.txt), [E4](evidence/tests.txt) |
| SC5 | Must | 1 lakh accepted, none lost | 100,000 accepted, 100,000 payments, 88,174 successes with as many subscriptions and invoices | Pass | T3 | [E3](evidence/crash-100k.txt) |

**About SC4.** This criterion failed at first. In the first crash test, 72 of 102,056 emails were sent twice, because a worker could die after sending an email and before recording it. Now each email is reserved before it is sent. If a worker dies, the next one asks the mail server whether it already has that email. The load test was also improved: it compares what the mail server received with what was recorded, which the first version did not do. The first results are in the repository history.

| Hypothesis | Verdict | What we learned |
|---|---|---|
| H1 | Supported, on one laptop | Accepting and processing are separate. The API accepted 10 lakh requests in 172.7 seconds without a retry, and the last payment was charged at 234.9 seconds |
| H2 | Supported, on one laptop | The database protects subscriptions and invoices. Emails needed their own protection, because sending one cannot be undone |
| H3 | Supported for killed processes and restarts | Clients saw errors and had to repeat requests. 1,295 charges were repeated with the same key, and the simulator billed none of them twice |

**Observations, not scored**

| Seconds from the first request | 1 lakh (T1) | 1 lakh with crashes (T3) | 10 lakh (T2) |
|---|---|---|---|
| All requests accepted | 17.9 | 23.3 | 172.7 |
| All payments charged | 26.3 | 59.6 | 234.9 |
| All invoices created | 35.7 | 69.7 | 250.5 |
| All emails sent | 85.5 | 118.4 | 814.7 |
| Slowest 1% of requests took at least | 0.996 | 1.438 | 1.132 |

- **Cost of the email fix:** Reserving and recording each email takes extra database work. All emails of the 10 lakh run were sent after 814.7 seconds, against 712.9 before the change. After a crash, interrupted emails wait at least a minute.
- **Scaling (T5, [E5](evidence/scaling.txt)):** Going from one to four worker and mailer containers of 1 CPU each cut the time for all emails from 74.9 to 31.5 seconds. Doubling the default setup did not help (26.0 against 22.3 seconds). These runs are from before the email change.
- **Small setup (T5):** The app in one process, with 1 CPU and 512 MB, handled 30,000 payments with matching counts. Kafka, RabbitMQ and Postgres need their own memory.
- **Tenant separation (T4):** The automated tests passed. No criterion was agreed for it.
- **Unexpected findings:** Postgres scanned far too many rows on new tables until the queries were changed, and a sudden burst of new connections left some clients waiting. Both are fixed and recorded in the [decision log](decisions.md).
- **How far to trust these results:** The counts are strong evidence for this setup. The speeds are not a forecast. One laptop ran everything, including the load generator, over 3,000 reused connections, with a simulated gateway answering in about 20 ms, a mail server that only counts, one copy of each service, and one reported run of each large test.

## 13. Cost and scale estimate

No cost was measured, and none is estimated here.

| Item | POC, measured | Production, estimated | Basis for the estimate |
|---|---|---|---|
| Cost per payment | Not measured | Not estimated | Needs the inputs listed below |
| Monthly running cost | Not measured | Not estimated | Needs the inputs listed below |
| Build cost for the next phase | | Not applicable | No next phase is planned |

**Resources measured in the 10 lakh run ([E2](evidence/load-10-lakh.txt)):**

- Data on disk: Postgres 2,995 MB, of which 2,065 MB is its write-ahead log; Kafka 673 MB; RabbitMQ 129 MB.
- Highest memory use: mailer 1,711 MB, Postgres 1,241 MB, Kafka 876 MB, worker 686 MB, RabbitMQ 464 MB, API 366 MB.

**Needed for an estimate, if one is ever wanted:** expected payments per month and at peak, how long data is kept, the hosting provider and its prices, the number of replicas, the gateway's fees, the mail provider's price per email, and staff time to operate it.

- **Main cost driver:** Not known yet. Emails with PDF invoices used the most processing time in this POC.
- **First limit we expect to hit when scaling:** On this laptop, most likely the CPU: the first 10 lakh run used 12.8 of 16 threads on average while processing payments ([E5](evidence/scaling.txt)). On larger hardware, the decision log expects Postgres. Neither was tested beyond one machine.

## 14. Gaps to production

These gaps are not planned work. They show what this POC did not prove. Effort is the author's rough judgement: S, M or L.

| Area | Tested in the POC? | Gap to close | Effort |
|---|---|---|---|
| Functional suitability: does what users need, correctly | Partly | Refunds, renewals, cancellations, and tenant screens for plans and rules | L |
| Performance efficiency: speed, capacity, resource use | Partly | Measure on production-like servers, with separate load machines and many separate connections | M |
| Compatibility: works with other systems | No | Connect a real gateway and a real mail provider with a message lookup | L |
| Interaction capability: usable and accessible | Partly | The dashboard was checked by its builder only, not by users | S |
| Reliability: availability, fault handling, recovery | Partly | Replicated services, loss of a server or disk, backup and restore | L |
| Security: confidentiality, integrity, access | Partly | Dashboard login, encrypted mail connection, encryption between services, secret storage, independent review | M |
| Maintainability: easy to change and test | Partly | 57 tests exist. No automatic checks run on the repository | S |
| Flexibility: scales and adapts to new environments | Partly | More workers helped on one machine. Several machines are untested | M |
| Safety: avoids harm to people, property, business | Partly | Protection against billing twice depends on the real gateway honouring the idempotency key | M |
| Operations: deployment, monitoring, backup, support | No | Deployment, alerts, backups, and a process for payments that need a person | L |
| Legal and compliance: licences, privacy, contracts | No | Payment card and privacy rules, tax rules for invoices, licences of service images | L |

Invoices also cannot show names in Hindi or Telugu until a suitable font is added.

## 15. Recommendation and decision: Gate 2

This is a proposal. The decision belongs to the sponsor.

- **Recommendation:** Accept the results and close the POC. Keep the project as a technical demonstration. This is not a go for production.
- **Reasons:** All five criteria passed. No accepted payment was lost, and every success had one subscription, one invoice and one email, also with crashes.
- **How this fits the decision rule:** Go, Conditional go and Pivot all lead to more work, and none is planned. Ending here is therefore a **Stop** by choice: the demonstration is finished and there is no business need to continue. It is not a stop because the approach failed.
- **What changed since the first tests:** The first crash test repeated 72 emails, so SC4 failed at first. The email worker was changed, and the crash test was run again without a repeat.
- **Confidence:** High that the counts are right for this setup. Low that the speeds carry over to other hardware or a real gateway.
- **Other options considered:** A further test phase on several servers with a real gateway is not proposed, because there is no business objective and there are no real customers. If that changes, start with section 14 and set targets before building.

| Decision maker | Decision | Comments | Date |
|---|---|---|---|
| Zero Client | [To fill: accept and close, or changes needed] | [To fill: comments] | [To fill: date] |

## 16. Next steps and closeout

| Action | Owner | Due |
|---|---|---|
| Hold the decision meeting | GANGADHAR | 2026-12-30 |
| Confirm the checks that were agreed before the build | Sponsor | 2026-12-30 |
| Confirm the targets, stop thresholds and priorities in section 3 | Sponsor | 2026-12-30 |
| Complete the closeout list below | GANGADHAR | After the decision |

- [ ] Decision shared with everyone involved
- [x] Report, code and evidence stored in this repository
- [x] Lessons learned recorded in the [decision log](decisions.md)
- [ ] Test data deleted or returned
- [x] Cloud resources shut down and billing stopped: none were used
- [ ] Accounts, keys and temporary access removed
- [ ] POC repository archived and marked "not for production"

---

# Appendices

## A. Evidence index

| ID | Description | Test | Date | Location |
|---|---|---|---|---|
| E1 | 1 lakh burst: counts, times and emails received | T1 | 2026-12-28 | [evidence/load-100k.txt](evidence/load-100k.txt) |
| E2 | 10 lakh burst: counts, times, memory and disk | T2 | 2026-12-28 | [evidence/load-10-lakh.txt](evidence/load-10-lakh.txt) |
| E3 | 1 lakh burst with crashes: faults, counts and emails received | T3 | 2026-12-28 | [evidence/crash-100k.txt](evidence/crash-100k.txt) |
| E4 | Automated tests, 57 of 57 passed | T4 | 2026-12-28 | [evidence/tests.txt](evidence/tests.txt) |
| E5 | 30,000 payments on six setups | T5 | 2026-12-28 | [evidence/scaling.txt](evidence/scaling.txt) |

## B. Decision log

The full log, with reasons and confidence, is in [decisions.md](decisions.md). These matter most to the result. The log does not record who made each decision.

| Date | Decision | Reason | Confidence | Made by |
|---|---|---|---|---|
| 2026-12-28 | Calculate the payment ID from the tenant and idempotency key | The database then refuses a repeated request without an extra index | High | Not recorded |
| 2026-12-28 | Write to Postgres in batches | Far more payments per second than one at a time | High | Not recorded |
| 2026-12-28 | An outage uses up no job attempts | An outage of the gateway or mail server is not the job's fault | High | Not recorded |
| 2026-12-28 | Run emails in a separate service with low priority | PDFs and emails were delaying payments | High | Not recorded |

## C. Change log for scope and criteria

| Date | Change | Reason | Effect on time or cost | Approved by |
|---|---|---|---|---|
| 2026-12-28 | Crash test extended to the API, mailer and Postgres | To cover every part | None recorded | No approval recorded |
| 2026-12-28 | Criteria written down with IDs after testing, using the checks agreed before the build | No plan document existed | None recorded | Not yet approved |
| 2026-12-28 | Recommendation changed from a second test phase to accepting and closing the POC | This is the final phase, with no business objective, real customers or budget | Removes the proposed targets for a next phase | Not yet approved |
| 2026-12-28 | Baseline of 1 lakh and target of 10 lakh written into section 3, with stop thresholds and priorities | Requested for the final version of this report | None | Not yet approved |
| 2026-12-28 | Email sending changed, and the tests repeated | SC4 failed in the first crash test | None recorded | Not yet approved |
