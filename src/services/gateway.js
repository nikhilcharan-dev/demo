import { Pool } from 'undici';
import { config } from '../shared/config.js';
import { transient } from '../shared/errors.js';

const STATUSES = new Set(['PENDING', 'SUCCESS', 'FAILED']);

export function createGateway() {
  const { origin, pathname } = new URL(config.gateway.url);
  const charges = `${pathname.replace(/\/+$/, '')}/charges`; // The URL may have a base path, such as /v1.
  const http = new Pool(origin, { connections: config.gateway.connections, headersTimeout: 10_000, bodyTimeout: 10_000 });

  async function request(options) {
    const { statusCode, body } = await http.request(options);
    if (statusCode !== 200) {
      await body.dump();
      const message = `Gateway answered ${statusCode}`;
      throw statusCode >= 500 || statusCode === 429 ? transient(message) : new Error(message);
    }
    const result = await body.json();
    if (!STATUSES.has(result.status)) throw new Error('Gateway sent an unknown status');
    return { status: result.status, ...(result.reason && { reason: String(result.reason).replace(/[\u0000-\u001f\u007f]+/g, ' ').slice(0, 300) }) };
  }

  return {
    /** The payment ID is the gateway's idempotency key, so repeating a charge cannot bill twice. */
    charge: ({ paymentId, tenantSlug, amountMinor, currency, email }) => request({
      method: 'POST',
      path: charges,
      headers: { 'content-type': 'application/json', 'idempotency-key': paymentId },
      body: JSON.stringify({ paymentId, merchant: tenantSlug, amountMinor, currency, email }),
    }),
    find: (paymentId) => request({ method: 'GET', path: `${charges}/${paymentId}` }),
    close: () => http.close(),
  };
}

/** Runs call for every item and separates the successes from the failures. */
export async function settle(items, call) {
  const results = await Promise.allSettled(items.map(call));
  const done = [];
  const failures = [];
  results.forEach((result, i) => {
    if (result.status === 'fulfilled') done.push({ item: items[i], value: result.value });
    else failures.push({ item: items[i], error: result.reason });
  });
  return { done, failures };
}
