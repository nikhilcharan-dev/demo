import { once } from 'node:events';
import { createServer } from 'node:net';
import { setTimeout as sleep } from 'node:timers/promises';
import Fastify from 'fastify';
import { config } from '../shared/config.js';
import { asTenant, createPool } from '../services/db.js';
import { isTransient } from '../shared/errors.js';
import { paymentIdFor, sha256 } from '../domain/ids.js';
import { INVOICE_COLUMNS, INVOICE_JOINS, createInvoiceRenderer, toInvoice } from '../invoices/invoices.js';
import { createProducer } from '../services/kafka.js';
import { log } from '../shared/log.js';
import { paymentBody, webhookBody } from '../domain/schemas.js';
import { createRateLimiter, createTenantLookup } from '../domain/tenants.js';
import { TOPICS } from '../services/topology.js';
import { verify } from '../domain/webhook-signature.js';

const problem = (statusCode, message) => Object.assign(new Error(message), { statusCode, expose: true });

export async function buildApi({ processes = 1 } = {}) {
  const pool = createPool('api', { max: 4 });
  const producer = createProducer({ maxBufferedMessages: config.api.maxInFlight });
  const renderer = createInvoiceRenderer({ maxThreads: 1, maxQueue: 100 });
  const tenants = createTenantLookup(pool);
  const allow = createRateLimiter(processes);
  const app = Fastify({ bodyLimit: 16 * 1024, keepAliveTimeout: 65_000, requestTimeout: 30_000, ajv: { customOptions: { coerceTypes: false, removeAdditional: false } } });
  // Must be below requestTimeout: otherwise a slow body is allowed this long instead.
  app.server.headersTimeout = 15_000;

  app.addHook('onClose', async () => {
    await producer.close();
    await Promise.all([pool.end(), renderer.close()]);
  });

  app.setErrorHandler((error, request, reply) => {
    if (error.statusCode < 500) return reply.code(error.statusCode).send({ error: error.message });
    if (error.expose || isTransient(error)) {
      return reply.code(503).header('retry-after', '1').send({ error: error.expose ? error.message : 'Temporarily unavailable. Try again.' });
    }
    log.error({ err: error, url: request.url }, 'request failed');
    return reply.code(500).send({ error: 'Internal error' });
  });

  /** Accepting means Kafka has it. On any failure the caller retries with the same key. */
  async function store(topic, key, value) {
    try {
      await producer.send(topic, [{ key, value }]);
    } catch (error) {
      log.warn({ error: error.message, topic }, 'Kafka did not confirm a message');
      throw problem(503, 'Not accepted. Try again with the same idempotency key.');
    }
  }

  async function authenticate(request) {
    const key = request.headers['x-api-key'];
    const tenant = typeof key === 'string' && key.length <= 200 ? await tenants.byApiKey(key) : null;
    if (!tenant) throw problem(401, 'Unknown API key');
    if (!allow(tenant)) throw problem(429, 'Rate limit reached. Try again shortly.');
    request.tenant = tenant;
  }
  app.decorateRequest('tenant', null);

  app.get('/health', async () => ({ ok: true }));

  app.post('/v1/payments', {
    onRequest: authenticate,
    schema: {
      headers: {
        type: 'object',
        required: ['idempotency-key'],
        properties: { 'idempotency-key': { type: 'string', pattern: '^[\\x21-\\x7e]{1,200}$' } },
      },
      body: paymentBody,
      response: { 202: { type: 'object', properties: { id: { type: 'string' }, status: { type: 'string' } } } },
    },
  }, async (request, reply) => {
    const { tenant, body } = request;
    // The price comes from the tenant's plan, never from the caller.
    const plan = tenant.plans.get(body.planId);
    if (!plan) throw problem(400, `Unknown plan "${body.planId}"`);
    const idempotencyKey = request.headers['idempotency-key'];
    const { name, email } = body.customer;
    const paymentId = paymentIdFor(tenant.id, idempotencyKey);
    await store(TOPICS.requested, paymentId, {
      paymentId,
      tenantId: tenant.id,
      tenantSlug: tenant.slug,
      idempotencyKey,
      requestHash: sha256(JSON.stringify([body.planId, name, email])).toString('hex'),
      planId: body.planId,
      name,
      email,
      amountMinor: plan.amountMinor,
      currency: plan.currency,
      receivedAt: new Date().toISOString(),
    });
    return reply.code(202).send({ id: paymentId, status: 'QUEUED' });
  });

  const byId = { onRequest: authenticate, schema: { params: { type: 'object', properties: { id: { type: 'string', format: 'uuid' } } } } };

  const findPayment = (request) => asTenant(pool, request.tenant.id, async (client) => (await client.query(
    `select p.status, p.received_at, p.updated_at, ${INVOICE_COLUMNS} from payments p ${INVOICE_JOINS}
     where p.tenant_id = $1 and p.id = $2`,
    [request.tenant.id, request.params.id],
  )).rows[0]);

  app.get('/v1/payments/:id', byId, async (request) => {
    const row = await findPayment(request);
    if (!row) throw problem(404, 'Not found. A payment accepted a moment ago may still be queued.');
    return {
      id: row.payment_id,
      status: row.status,
      failureReason: row.failure_reason,
      amountMinor: Number(row.amount_minor),
      currency: row.currency,
      receivedAt: row.received_at,
      updatedAt: row.updated_at,
      subscription: row.starts_at && { plan: row.plan_name, startsAt: row.starts_at, endsAt: row.ends_at },
      invoiceNumber: row.invoice_no && toInvoice(row).number,
    };
  });

  app.get('/v1/payments/:id/invoice', byId, async (request, reply) => {
    const row = await findPayment(request);
    if (!row?.invoice_no) throw problem(404, 'No invoice for this payment');
    const invoice = toInvoice(row);
    return reply.type('application/pdf')
      .header('content-disposition', `inline; filename="${invoice.number}.pdf"`)
      .send(await renderer.render(invoice));
  });

  await app.register(async (scope) => {
    // The signature covers the exact bytes, so check it before parsing.
    scope.addContentTypeParser('application/json', { parseAs: 'buffer' }, (request, body, done) => done(null, body));
    scope.post('/v1/webhooks/:tenant', async (request) => {
      const tenant = await tenants.forWebhook(request.params.tenant);
      const headers = { timestamp: request.headers['x-webhook-timestamp'], signature: request.headers['x-webhook-signature'] };
      if (!tenant || !Buffer.isBuffer(request.body) || !verify(tenant.secret, headers, request.body)) {
        throw problem(401, 'Invalid signature');
      }
      let event;
      try {
        event = JSON.parse(request.body);
      } catch {
        throw problem(400, 'Invalid JSON');
      }
      if (!request.validateInput(event, webhookBody)) throw problem(400, 'Invalid event');
      await store(TOPICS.status, event.paymentId, {
        paymentId: event.paymentId,
        tenantId: tenant.id,
        status: event.status,
        source: 'webhook',
        eventId: event.eventId,
        ...(event.reason && { reason: event.reason }),
      });
      return { received: true };
    });
  });

  return app;
}

/**
 * A busy Node process accepts about one connection per turn of its event loop, so in a sudden
 * burst the last clients would wait until the load ends. With several sockets on the same port,
 * every turn accepts one from each. Linux only: elsewhere there is one socket.
 */
async function listenOnManySockets(app, { host, port, listeners }) {
  const shared = process.platform === 'linux' ? { reusePort: true, exclusive: true } : {};
  // The HTTP server itself must listen too: only then does it close requests that never finish.
  await app.listen({ host, port, backlog: 4096, ...shared });
  if (process.platform !== 'linux') return [];
  const sockets = Array.from({ length: listeners - 1 }, () =>
    createServer({ noDelay: true, keepAlive: true }, (socket) => app.server.emit('connection', socket)));
  await Promise.all(sockets.map((socket) => {
    socket.listen({ host, port, backlog: 4096, ...shared });
    return once(socket, 'listening');
  }));
  return sockets;
}

export async function runApi({ signal, processes }) {
  const app = await buildApi({ processes });
  let sockets = [];
  try {
    sockets = await listenOnManySockets(app, config.api);
    log.info({ port: config.api.port }, 'API listening');
    if (!signal.aborted) await once(signal, 'abort');
  } finally {
    // Stop accepting, let running requests finish, then close Kafka and Postgres.
    const closed = [app.server, ...sockets].map((socket) => new Promise((resolve) => { socket.close(resolve); }));
    const idle = setInterval(() => app.server.closeIdleConnections(), 100);
    await Promise.race([Promise.all(closed), sleep(10_000, null, { ref: false })]);
    clearInterval(idle);
    app.server.closeAllConnections(); // Only what is still open after the time limit.
    await app.close();
  }
}
