import { availableParallelism } from 'node:os';

const required = (name) => {
  const value = process.env[name];
  if (!value) throw new Error(`Missing ${name}. Run "npm run env" to create .env`);
  return value;
};

const integer = (name, fallback) => {
  const value = Number(fallback === undefined ? required(name) : (process.env[name] || fallback));
  if (!Number.isInteger(value) || value < 1) throw new Error(`${name} must be a positive integer`);
  return value;
};

/** One process per CPU, but never more than the memory can hold. */
function defaultProcesses() {
  const memory = process.constrainedMemory() || Infinity;
  const byMemory = Math.floor(memory / (300 * 1024 * 1024));
  return Math.max(1, Math.min(availableParallelism(), byMemory));
}

export const config = {
  roles: (process.env.ROLES || 'all').split(',').map((role) => role.trim()),
  processes: process.env.PROCESSES === 'auto' ? defaultProcesses() : integer('PROCESSES', 1),
  logLevel: process.env.LOG_LEVEL || 'info',
  postgres: {
    host: required('POSTGRES_HOST'),
    port: integer('POSTGRES_PORT'),
    database: required('POSTGRES_DB'),
    poolSize: integer('POSTGRES_POOL_SIZE', 6),
    users: {
      admin: { user: process.env.POSTGRES_ADMIN_USER, password: process.env.POSTGRES_ADMIN_PASSWORD },
      api: { user: 'demo_api', password: required('POSTGRES_API_PASSWORD') },
      worker: { user: 'demo_worker', password: required('POSTGRES_WORKER_PASSWORD') },
    },
  },
  kafka: {
    brokers: required('KAFKA_BROKERS').split(','),
    partitions: integer('KAFKA_PARTITIONS', 24),
    replication: integer('KAFKA_REPLICATION', 1),
  },
  rabbitmq: { url: required('RABBITMQ_URL') },
  smtp: {
    host: required('SMTP_HOST'),
    port: integer('SMTP_PORT'),
    connections: integer('SMTP_CONNECTIONS', 5),
    apiUrl: process.env.MAIL_API_URL || 'http://127.0.0.1:8035',
    from: process.env.MAIL_FROM || 'billing@demo.example',
  },
  api: {
    host: process.env.API_HOST || '127.0.0.1',
    port: integer('API_PORT', 4100),
    listeners: integer('API_LISTENERS', 64),
    // Requests held in memory while Kafka confirms them. Beyond this the API answers 503.
    maxInFlight: integer('API_MAX_IN_FLIGHT', 20_000),
  },
  dashboard: { host: process.env.DASHBOARD_HOST || '127.0.0.1', port: integer('DASHBOARD_PORT', 4101) },
  gateway: { url: process.env.GATEWAY_URL || 'http://127.0.0.1:4102', connections: integer('GATEWAY_CONNECTIONS', 128) },
  batchSize: integer('BATCH_SIZE', 500),
  pendingRecheckSeconds: integer('PENDING_RECHECK_SECONDS', 60),
};
