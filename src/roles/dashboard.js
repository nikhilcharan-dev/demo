import { once } from 'node:events';
import { readFile } from 'node:fs/promises';
import { setTimeout as sleep } from 'node:timers/promises';
import amqp from 'amqplib';
import Fastify from 'fastify';
import { config } from '../shared/config.js';
import { log } from '../shared/log.js';
import { createStats } from '../dashboard/stats.js';

/** An operator's view across all tenants. It has no login, so it must stay on a private address. */
export async function runDashboard({ pool, signal }) {
  const page = await readFile(new URL('../dashboard/index.html', import.meta.url), 'utf8');
  let connection;
  let channel;
  const rabbit = async () => {
    if (!connection) {
      connection = await amqp.connect(config.rabbitmq.url);
      const reset = () => { connection = undefined; channel = undefined; };
      connection.on('error', reset);
      connection.on('close', reset);
    }
    if (!channel) {
      channel = await connection.createChannel();
      channel.on('error', () => { channel = undefined; });
    }
    return channel;
  };
  const stats = createStats({ pool, rabbit });
  const viewers = new Set();
  let latest;

  // Counting is work for Postgres, so it happens only while someone watches, once for all
  // viewers, and it takes at most a tenth of the time.
  async function poll() {
    while (!signal.aborted) {
      let pause = 1000;
      if (viewers.size > 0) {
        const started = performance.now();
        try {
          latest = `data: ${JSON.stringify(await stats.read())}\n\n`;
        } catch (error) {
          log.warn({ error: error.message }, 'dashboard could not read the counts');
          latest = 'event: unavailable\ndata: {}\n\n';
        }
        for (const viewer of viewers) viewer.write(latest);
        pause = Math.max(1000, (performance.now() - started) * 9);
      }
      await sleep(pause, null, { signal }).catch(() => {});
    }
  }

  const app = Fastify({ forceCloseConnections: true });
  app.get('/health', async () => ({ ok: true }));
  app.get('/', (request, reply) => reply.type('text/html; charset=utf-8')
    .header('content-security-policy', "default-src 'none'; style-src 'unsafe-inline'; script-src 'unsafe-inline'; connect-src 'self'; img-src data:")
    .send(page));
  app.get('/events', (request, reply) => {
    reply.hijack();
    reply.raw.writeHead(200, { 'content-type': 'text/event-stream', 'cache-control': 'no-store' });
    if (latest) reply.raw.write(latest);
    viewers.add(reply.raw);
    reply.raw.on('close', () => viewers.delete(reply.raw));
  });

  try {
    await app.listen({ host: config.dashboard.host, port: config.dashboard.port });
    log.info({ port: config.dashboard.port }, 'dashboard listening');
    const polling = poll();
    if (!signal.aborted) await once(signal, 'abort');
    await polling;
  } finally {
    await app.close();
    await stats.close().catch(() => {});
    await connection?.close().catch(() => {});
  }
}
