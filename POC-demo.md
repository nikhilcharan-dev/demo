# Proof of Concept: demo, a multi-tenant payment pipeline

| | |
|---|---|
| **POC ID** | POC-001 |
| **Mode** | Full. There is more than one serious technical risk |
| **Status** | Final phase. Testing complete, waiting for the decision meeting |
| **Sponsor and decision maker** | [To fill: name, role] |
| **POC lead** | J SAI GANGADHAR |
| **Team** | JAMI SOLUTIONS |
| **Start and end dates** | Build and tests: 2026-12-28, from the decision log, evidence files and commits |
| **Decision meeting** | 2026-12-30 (Wednesday) |
| **Document version** | 0.2, 2026-12-28 |

Text in square brackets that starts with "To fill" is left open on purpose, for the sponsor to complete.

## Decision summary

- **Question:** Can a Node.js system built on Kafka, RabbitMQ and Postgres accept a burst of 10 lakh (1,000,000) payment requests, process all of them and lose none, even when parts of it fail?
- **Answer:** Partly. No payment was lost at 1 lakh (100,000), at 10 lakh, or at 1 lakh with crashes. In the crash run, 72 emails were sent more than once.
- **Proposed recommendation:** Accept the results and close the POC. This is the final phase, and no further phase is planned. It is not a go for production.
- **Why:** Payments, subscriptions and invoices matched exactly in all three large runs (SC1, SC2, SC3, SC5). The "one email" check failed under crashes (SC4).
- **Criteria passed:** 4 of 5. No priorities were set before the build, so "Must criteria passed" cannot be stated.
- **Estimated cost and time for the next phase:** Not applicable. No next phase is planned, and no cost was measured.
- **Biggest remaining gap:** Everything ran on one laptop, with one copy each of Kafka, RabbitMQ and Postgres and a simulated payment gateway.
- **Decision needed:** Accept the POC with the repeated emails as a known limit, or ask for that to be fixed before closing. To be decided at the meeting on 2026-12-30.

---

# Part A: Plan

**This document was written after the build and the tests.** No plan was approved at Gate 1, and the sections below describe the plan in hindsight.

These checks were agreed before building:

1. Send 1 lakh requests, then 10 lakh.
2. Kill workers and restart Kafka and RabbitMQ during a run.
3. Compare the counts: every `202` answer has one payment, and every success has one subscription, one invoice and an email.

No numeric target, baseline, stop threshold or priority was agreed. The project files hold no dated copy of the agreement either, so the sponsor should confirm it.

## 1. Problem and business objective

- **Problem:** When many customers pay at the same moment, doing all the work inside one API call is fragile. The gateway is slow, emails take time, and a crash can lose work.
- **Who is affected:** Businesses that sell subscriptions, called tenants here, and their customers. There are no real customers. The two tenants in the project are samples
- **Cost of the problem today:** Not applicable. No real business is using this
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

The metrics were agreed before the build. The other columns were not.

| ID | Hypothesis | Metric | Baseline today | Target | Stop threshold | Priority |
|---|---|---|---|---|---|---|
| SC1 | H1 | 1 lakh burst: every `202` has one payment | Not set before the build | Counts match | Not set before the build | Not set before the build |
| SC2 | H1 | 10 lakh burst: every `202` has one payment | Not set before the build | Counts match | Not set before the build | Not set before the build |
| SC3 | H2 | Every success has one subscription and one invoice | Not set before the build | Counts match | Not set before the build | Not set before the build |
| SC4 | H2 | Every success has one email | Not set before the build | One email each | Not set before the build | Not set before the build |
| SC5 | H3 | With workers killed and Kafka and RabbitMQ restarted mid-run: every `202` has one payment, subscription counts and invoice counts still match | Not set before the build | Counts match | Not set before the build | Not set before the build |

There was no speed, cost or business criterion. Speeds in this document are observations and are not scored.

No new targets are proposed, because this is the final phase.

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
| T4 | SC3, SC4 | Automated tests, including repeated requests, late and forged webhooks, bad data and access by another tenant | 45 tests on a clean database | All pass | JAMI SOLUTIONS |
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
- [ ] Baseline is measured: no baseline exists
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
| Sponsor and decision maker | [To fill: name] | Decision meeting |
| POC lead | J SAI GANGADHAR | Not recorded |
| Technical lead | No separate person named | Not recorded |
| Business or domain expert | No separate person named | Not recorded |
| Data and security contact | No separate person named | Not recorded |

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
| R3 | Customers get an email twice after a crash | High after a crash | Low | Accept as a known limit, or change how emails are recorded before closing | J SAI GANGADHAR |
| R4 | A real gateway is slower, limits calls or behaves differently | High | High | Reduce: test against a gateway's sandbox | None |
| R5 | The mail provider's sending limit delays invoices | Medium | Medium | Reduce: agree the limit, and measure with a real provider | None |
| R6 | The Kafka client is young and less proven | Medium | Medium | Reduce: the API and workers use it through one file, so it can be replaced | None |
| R7 | POC code is used as the product | Medium | High | Avoid: treat it as a new decision and close section 14 first | J SAI GANGADHAR |

Likelihood and impact are the author's judgement.

## Plan approval: Gate 1

This gate was not held before the build. A signature here confirms after the fact that the criteria in section 3 are a fair way to judge this POC.

| Role | Name | Decision | Date |
|---|---|---|---|
| Sponsor | [To fill: name] | [To fill: Approved or Changes needed] | [To fill: date] |
| POC lead | J SAI GANGADHAR | [To fill: Approved or Changes needed] | [To fill: date] |
| Security, if required | Not named | Proposed as not required, see section 8 | |

---

# Part B: Report

## 11. What was built

- **Built:** An API, seven background workers including the rule engine, a separate email worker, a live dashboard, a gateway simulator, and load and crash tests. The code is in this repository, package version 0.1.0.
- **How to run it:** [README.md](README.md)
- **Demo:** Runs locally. Start it with the README, or open the [project page](index.html) for an explanation without running anything.

| Difference from the plan | Reason | Effect on the results |
|---|---|---|
| The crash test also killed the API and mailer and restarted Postgres | To cover every part | Makes the test harder than agreed |
| Postgres shared memory was raised after the 10 lakh run | One counting query of the test ran out of shared memory and was repeated | None on the counts. The run was not repeated with the change |
| A time limit for request headers was added on the same day | Half-sent requests stayed open for over 80 seconds | None expected. The project files do not show whether the 10 lakh run included it |

The automated tests (E4) ran after the large runs, on the final settings.

## 12. Results

| Criterion | Priority | Target | Measured result | Status | Tests | Evidence |
|---|---|---|---|---|---|---|
| SC1 | Not set | Counts match | 100,000 accepted, 100,000 payments, all finished | Pass | T1 | [E1](evidence/load-100k.txt) |
| SC2 | Not set | Counts match | 1,000,000 accepted, 1,000,000 payments, all finished | Pass | T2 | [E2](evidence/load-10-lakh.txt) |
| SC3 | Not set | Counts match | Successes, subscriptions and invoices equal in every run: 88,034, then 879,585, then 87,935 with crashes | Pass | T1, T2, T3, T4 | [E1](evidence/load-100k.txt), [E2](evidence/load-10-lakh.txt), [E3](evidence/crash-100k.txt), [E4](evidence/tests.txt) |
| SC4 | Not set | One email each | No repeats in the two normal runs. 72 emails sent more than once in the crash run | **Fail**, because of the crash run | T1, T2, T3, T4 | [E1](evidence/load-100k.txt), [E2](evidence/load-10-lakh.txt), [E3](evidence/crash-100k.txt), [E4](evidence/tests.txt) |
| SC5 | Not set | Counts match | 100,000 accepted, 100,000 payments, 87,935 successes with as many subscriptions and invoices | Pass | T3 | [E3](evidence/crash-100k.txt) |

**About SC4.** The load test's own check, "every success has one subscription, invoice and email", printed PASS in the crash run. It counts the emails recorded in the database, where a repeat leaves only one row. The mail server received 102,128 emails, of which 102,056 were different. The evidence does not say whether the 72 repeated emails were invoices or other messages. The database has an email record for every success.

| Hypothesis | Verdict | What we learned |
|---|---|---|
| H1 | Supported, on one laptop | Accepting and processing are separate. The API accepted 10 lakh requests in 137.1 seconds without a retry, and the last payment was charged at 202.2 seconds |
| H2 | Partly supported | It holds for subscriptions and invoices, which the database protects. It does not hold for emails: a crash between sending and recording repeats them |
| H3 | Supported for killed processes and restarts | Clients saw errors and had to repeat requests. 1,232 charges were repeated with the same key, and the simulator billed none of them twice |

**Observations, not scored**

| Seconds from the first request | 1 lakh (T1) | 1 lakh with crashes (T3) | 10 lakh (T2) |
|---|---|---|---|
| All requests accepted | 13.4 | 20.1 | 137.1 |
| All payments charged | 19.3 | 51.1 | 202.2 |
| All invoices created | 30.1 | 61.5 | 210.1 |
| All emails sent | 67.5 | 98.8 | 712.9 |
| Slowest 1% of requests took at least | 0.771 | 4.414 | 0.747 |

- **Scaling (T5, [E5](evidence/scaling.txt)):** Going from one to four worker and mailer containers of 1 CPU each cut the time for all emails from 74.9 to 31.5 seconds. Doubling the default setup did not help (26.0 against 22.3 seconds).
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

- Data on disk: Postgres 2,973 MB, of which 2,049 MB is its write-ahead log; Kafka 673 MB; RabbitMQ 64 MB.
- Highest memory use: mailer 1,656 MB, Postgres 1,287 MB, Kafka 872 MB, worker 693 MB, RabbitMQ 469 MB, API 360 MB.

**Needed for an estimate, if one is ever wanted:** expected payments per month and at peak, how long data is kept, the hosting provider and its prices, the number of replicas, the gateway's fees, the mail provider's price per email, and staff time to operate it.

- **Main cost driver:** Not known yet. Emails with PDF invoices used the most processing time in this POC.
- **First limit we expect to hit when scaling:** On this laptop, most likely the CPU: the 10 lakh run used 12.8 of 16 threads on average while processing payments ([E5](evidence/scaling.txt)). On larger hardware, the decision log expects Postgres. Neither was tested beyond one machine.

## 14. Gaps to production

These gaps are not planned work. They show what this POC did not prove. Effort is the author's rough judgement: S, M or L.

| Area | Tested in the POC? | Gap to close | Effort |
|---|---|---|---|
| Functional suitability: does what users need, correctly | Partly | Refunds, renewals, cancellations, and tenant screens for plans and rules | L |
| Performance efficiency: speed, capacity, resource use | Partly | Measure on production-like servers, with separate load machines and many separate connections | M |
| Compatibility: works with other systems | No | Connect a real gateway and a real mail provider | L |
| Interaction capability: usable and accessible | Partly | The dashboard was checked by its builder only, not by users | S |
| Reliability: availability, fault handling, recovery | Partly | Replicated services, loss of a server or disk, backup and restore, repeated emails | L |
| Security: confidentiality, integrity, access | Partly | Dashboard login, encrypted mail connection, encryption between services, secret storage, independent review | M |
| Maintainability: easy to change and test | Partly | 45 tests exist. No automatic checks run on the repository | S |
| Flexibility: scales and adapts to new environments | Partly | More workers helped on one machine. Several machines are untested | M |
| Safety: avoids harm to people, property, business | Partly | Protection against billing twice depends on the real gateway honouring the idempotency key | M |
| Operations: deployment, monitoring, backup, support | No | Deployment, alerts, backups, and a process for payments that need a person | L |
| Legal and compliance: licences, privacy, contracts | No | Payment card and privacy rules, tax rules for invoices, licences of service images | L |

Invoices also cannot show names in Hindi or Telugu until a suitable font is added.

## 15. Recommendation and decision: Gate 2

This is a proposal. The decision belongs to the sponsor.

- **Recommendation:** Accept the results and close the POC. Keep the project as a technical demonstration. This is not a go for production.
- **Reasons:** SC1, SC2, SC3 and SC5 passed: no accepted payment was lost, and every success had one subscription and one invoice, also with crashes. SC4 failed: 72 emails were repeated in the crash run.
- **How this fits the decision rule:** Go, Conditional go and Pivot all lead to more work, and none is planned. Ending here is therefore a **Stop** by choice: the demonstration is finished and there is no business need to continue. It is not a stop because the approach failed.
- **The one open point is SC4:**
  - If a repeated email after a crash is acceptable for a demonstration, close the POC and keep it as a known limit.
  - If it is not, fix it before closing and run the crash test again. One approach is recording the intent to send before sending. That trades repeated emails for a small chance that one is never sent.
- **Confidence:** High that the counts are right for this setup. Low that the speeds carry over to other hardware or a real gateway.
- **Other options considered:** A further test phase on several servers with a real gateway is not proposed, because there is no business objective and there are no real customers. If that changes, start with section 14 and set targets before building.

| Decision maker | Decision | Comments | Date |
|---|---|---|---|
| [To fill: name, role] | [To fill: accept and close, or fix repeated emails first] | [To fill: comments] | [To fill: date] |

## 16. Next steps and closeout

| Action | Owner | Due |
|---|---|---|
| Hold the decision meeting | J SAI GANGADHAR | 2026-12-30 |
| Confirm the checks that were agreed before the build | Sponsor | 2026-12-30 |
| Record the decision on repeated emails (SC4) | Sponsor | 2026-12-30 |
| Complete the closeout list below | J SAI GANGADHAR | After the decision |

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
| E3 | 1 lakh burst with crashes: faults, counts and repeated emails | T3 | 2026-12-28 | [evidence/crash-100k.txt](evidence/crash-100k.txt) |
| E4 | Automated tests, 45 of 45 passed | T4 | 2026-12-28 | [evidence/tests.txt](evidence/tests.txt) |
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
