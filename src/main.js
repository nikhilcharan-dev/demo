import cluster from 'node:cluster';
import { setTimeout as sleep } from 'node:timers/promises';
import { config } from './shared/config.js';
import { createPool } from './services/db.js';
import { createProducer } from './services/kafka.js';
import { log } from './shared/log.js';
import { runApi } from './roles/api.js';
import { runCharge } from './roles/charge.js';
import { runDashboard } from './roles/dashboard.js';
import { runEmails } from './roles/emails.js';
import { runIntake } from './roles/intake.js';
import { runInvoices } from './roles/invoices.js';
import { runRecheck } from './roles/recheck.js';
import { runRelay } from './roles/relay.js';
import { runRules } from './roles/rules.js';
import { runSubscriptions } from './roles/subscriptions.js';

const ROLES = {
  api: runApi,
  intake: runIntake,
  relay: runRelay,
  charge: runCharge,
  rules: runRules,
  recheck: runRecheck,
  subscriptions: runSubscriptions,
  invoices: runInvoices,
  emails: runEmails,
  dashboard: runDashboard,
};

const names = config.roles.includes('all') ? Object.keys(ROLES) : config.roles;
for (const name of names) if (!Object.hasOwn(ROLES, name)) throw new Error(`Unknown role "${name}". Use: all, ${Object.keys(ROLES).join(', ')}`);

const shutdown = new AbortController();
for (const name of ['SIGTERM', 'SIGINT']) process.on(name, () => shutdown.abort());

/**
 * A role runs until it fails, then starts again. Nothing is confirmed to Kafka or RabbitMQ
 * before its work is stored, so a restart repeats work and never loses it.
 */
async function supervise(name, context) {
  const { signal } = context;
  let failures = 0;
  while (!signal.aborted) {
    const started = Date.now();
    try {
      await ROLES[name](context);
      if (signal.aborted) return;
      throw new Error('stopped unexpectedly');
    } catch (error) {
      if (signal.aborted) return;
      failures = Date.now() - started > 60_000 ? 1 : failures + 1;
      const delay = Math.min(10_000, 250 * 2 ** failures);
      log.error({ role: name, error: error.message, stack: error.stack, retryInMs: delay }, 'role failed, restarting');
      await sleep(delay, null, { signal }).catch(() => {});
    }
  }
}

async function runProcess() {
  const { signal } = shutdown;
  // Unfinished work is not confirmed yet, so leaving it behind is safe. Hanging is not.
  signal.addEventListener('abort', () => setTimeout(() => {
    log.warn('shutdown took too long, exiting');
    process.exit(1);
  }, 20_000).unref());
  const pool = createPool('worker');
  const producer = createProducer();
  log.info({ roles: names }, 'started');
  await Promise.all(names.map((name) => supervise(name, { pool, producer, signal, processes: config.processes })));
  await producer.close();
  await pool.end();
  log.info('stopped');
  // A hanging socket must not keep the container alive.
  process.exit(0);
}

if (config.processes > 1 && cluster.isPrimary) {
  cluster.schedulingPolicy = cluster.SCHED_RR;
  for (let i = 0; i < config.processes; i++) cluster.fork();
  cluster.on('exit', (worker, code) => {
    if (shutdown.signal.aborted) return;
    log.error({ worker: worker.process.pid, code }, 'process died, starting another');
    setTimeout(() => { if (!shutdown.signal.aborted) cluster.fork(); }, 1000);
  });
  shutdown.signal.addEventListener('abort', () => {
    for (const worker of Object.values(cluster.workers)) worker.process.kill('SIGTERM');
  });
} else {
  await runProcess();
}
