// Stands in for the payment gateway and, during load tests, for the mail server.
// Nothing here talks to the outside.
import { createHmac, hash, randomUUID } from 'node:crypto';
import { createServer } from 'node:http';
import { createServer as createTcpServer } from 'node:net';
import { setTimeout as sleep } from 'node:timers/promises';
import { Agent, request } from 'undici';

const env = (name, fallback) => process.env[name] || fallback;
const PORT = Number(env('SIM_PORT', 4102));
const SMTP_PORT = Number(env('SIM_SMTP_PORT', 4125));
const HOST = env('SIM_HOST', '127.0.0.1');
const API_URL = env('SIM_API_URL', 'http://127.0.0.1:4100');
const LATENCY_MS = Number(env('SIM_LATENCY_MS', 20));
const SECRETS = { alpha: process.env.SEED_ALPHA_WEBHOOK_SECRET, beta: process.env.SEED_BETA_WEBHOOK_SECRET };

const charges = new Map();
const stats = { charges: 0, repeatedCharges: 0, webhooksDelivered: 0, webhooksFailed: 0 };
const mail = { received: 0, withPdf: 0, ids: new Set() };
const agent = new Agent({ connections: 32 });

/** Test addresses choose the outcome, like a gateway's test cards. Others: 80/10/10 by ID. */
function plan(paymentId, email) {
  const byAddress = {
    success: ['SUCCESS'],
    fail: ['FAILED'],
    pending: ['PENDING', 'SUCCESS', 'webhook'],
    'pending-fail': ['PENDING', 'FAILED', 'webhook'],
    silent: ['PENDING', 'SUCCESS', 'silent'],
  }[email.split('@')[0]];
  if (byAddress) return byAddress;
  const roll = hash('sha256', paymentId, 'buffer').readUInt16BE(0) % 100;
  if (roll < 80) return ['SUCCESS'];
  if (roll < 90) return ['FAILED'];
  if (roll < 97) return ['PENDING', 'SUCCESS', 'webhook'];
  if (roll < 99) return ['PENDING', 'FAILED', 'webhook'];
  return ['PENDING', 'SUCCESS', 'silent'];
}

const reasonFor = (status) => (status === 'FAILED' ? { reason: 'Card declined by the bank' } : {});

async function deliver(paymentId, merchant, status) {
  const body = JSON.stringify({ eventId: randomUUID(), paymentId, status, ...reasonFor(status) });
  // One in ten webhooks is delivered twice, as real gateways do.
  let remaining = Math.random() < 0.1 ? 2 : 1;
  for (let attempt = 0; attempt < 30 && remaining > 0; attempt++) {
    const timestamp = String(Math.floor(Date.now() / 1000));
    try {
      const response = await request(`${API_URL}/v1/webhooks/${merchant}`, {
        method: 'POST',
        dispatcher: agent,
        headers: {
          'content-type': 'application/json',
          'x-webhook-timestamp': timestamp,
          'x-webhook-signature': createHmac('sha256', SECRETS[merchant]).update(`${timestamp}.${body}`).digest('hex'),
        },
        body,
      });
      await response.body.dump();
      if (response.statusCode === 200) {
        stats.webhooksDelivered++;
        remaining--;
        continue;
      }
    } catch { /* The API is down: try again below. */ }
    await sleep(Math.min(5000, 200 * 2 ** attempt));
  }
  if (remaining > 0) stats.webhooksFailed++;
}

function charge({ paymentId, merchant, email }) {
  const existing = charges.get(paymentId);
  if (existing) {
    stats.repeatedCharges++;
    return existing.status;
  }
  stats.charges++;
  const [status, final, how] = plan(paymentId, email);
  const record = { status };
  charges.set(paymentId, record);
  if (final) {
    setTimeout(() => {
      record.status = final;
      if (how === 'webhook') deliver(paymentId, merchant, final);
    }, 1000 + Math.random() * 4000);
  }
  return status;
}

createServer(async (req, res) => {
  const send = (code, value) => {
    const body = JSON.stringify(value);
    res.writeHead(code, { 'content-type': 'application/json', 'content-length': Buffer.byteLength(body) }).end(body);
  };
  if (req.method === 'POST' && req.url === '/charges') {
    const chunks = [];
    for await (const part of req) chunks.push(part);
    const status = charge(JSON.parse(Buffer.concat(chunks)));
    await sleep(LATENCY_MS * (0.5 + Math.random()));
    return send(200, { status, ...reasonFor(status) });
  }
  if (req.method === 'GET' && req.url.startsWith('/charges/')) {
    const record = charges.get(req.url.slice(9));
    return record ? send(200, { status: record.status, ...reasonFor(record.status) }) : send(404, {});
  }
  // The part of Mailpit's search API that the email worker uses.
  if (req.method === 'GET' && req.url.startsWith('/api/v1/search?')) {
    const id = /message-id:"([^"]+)"/.exec(new URL(req.url, 'http://sim').searchParams.get('query'))?.[1];
    return send(200, { messages_count: mail.ids.has(hash('sha1', `<${id}>`, 'base64url')) ? 1 : 0 });
  }
  if (req.url === '/stats') {
    return send(200, { ...stats, mail: { received: mail.received, unique: mail.ids.size, withPdf: mail.withPdf } });
  }
  return send(404, {});
}).listen(PORT, HOST, () => console.log(`Simulator on ${PORT}, SMTP on ${SMTP_PORT}`));

// A mail server that accepts and counts. Load tests use it because a real inbox is the slow part.
// noDelay: otherwise each reply waits up to 40 ms for the client.
createTcpServer({ noDelay: true }, (socket) => {
  let buffer = '';
  let inData = false;
  socket.setEncoding('latin1');
  socket.on('error', () => socket.destroy());
  socket.write('220 simulator\r\n');
  socket.on('data', (part) => {
    buffer += part;
    while (true) {
      if (inData) {
        const end = buffer.indexOf('\r\n.\r\n');
        if (end < 0) return;
        const message = buffer.slice(0, end);
        buffer = buffer.slice(end + 5);
        inData = false;
        mail.received++;
        // Hashed into a new short string: a slice would keep the whole email in memory.
        mail.ids.add(hash('sha1', /^message-id:\s*(\S+)/im.exec(message)?.[1] ?? '', 'base64url'));
        if (message.includes('application/pdf')) mail.withPdf++;
        socket.write('250 OK\r\n');
        continue;
      }
      const end = buffer.indexOf('\r\n');
      if (end < 0) return;
      const command = buffer.slice(0, end).slice(0, 4).toUpperCase();
      buffer = buffer.slice(end + 2);
      if (command === 'EHLO') socket.write('250-simulator\r\n250 PIPELINING\r\n');
      else if (command === 'DATA') { inData = true; socket.write('354 Go on\r\n'); }
      else if (command === 'QUIT') socket.end('221 Bye\r\n');
      else socket.write('250 OK\r\n');
    }
  });
}).listen(SMTP_PORT, HOST);
