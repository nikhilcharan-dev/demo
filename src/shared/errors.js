import { setTimeout as sleep } from 'node:timers/promises';
import { log } from './log.js';

const NETWORK = new Set([
  'ECONNREFUSED', 'ECONNRESET', 'ETIMEDOUT', 'EPIPE', 'ENOTFOUND', 'EAI_AGAIN', 'EHOSTUNREACH',
  'UND_ERR_CONNECT_TIMEOUT', 'UND_ERR_HEADERS_TIMEOUT', 'UND_ERR_BODY_TIMEOUT', 'UND_ERR_SOCKET', // gateway
  'ECONNECTION', 'ESOCKET', 'EDNS', // mail
]);

/** Marks an error as an outage when its code does not say so. */
export const transient = (message, cause) => Object.assign(new Error(message, { cause }), { transient: true });

/** The service is unavailable or the transaction lost a race: the same work can succeed later. */
export function isTransient(error) {
  if (error.transient || NETWORK.has(error.code)) return true;
  // The mail server says "try again later".
  if (error.responseCode >= 400 && error.responseCode < 500) return true;
  // Postgres classes: connection, serialization or deadlock, resources, lock, shutdown.
  if (/^(08|40|53|55|57)/.test(error.code ?? '')) return true;
  return /connection terminated|query read timeout|timeout exceeded when trying to connect|connection timeout/i.test(error.message ?? '');
}

/** Postgres rejected the values themselves, so repeating the same record can never work. */
export const isBadData = (error) => /^(22|23)...$/.test(error.code ?? '');

/**
 * Calls handle(items). If Postgres refuses the data, halves the group until the bad record stands
 * alone, so one record cannot block or discard the others. Returns [{ item, error }].
 */
export async function isolateBadData(items, handle) {
  try {
    return (await handle(items)) ?? [];
  } catch (error) {
    if (!isBadData(error)) throw error;
    if (items.length === 1) return [{ item: items[0], error }];
    const middle = items.length >> 1;
    return [...await isolateBadData(items.slice(0, middle), handle), ...await isolateBadData(items.slice(middle), handle)];
  }
}

/** Repeats work until the service is back. Anything else is thrown. */
export async function retryTransient(work, signal, label) {
  for (let attempt = 0; ; attempt++) {
    try {
      return await work();
    } catch (error) {
      if (!isTransient(error) || signal.aborted) throw error;
      const delay = Math.min(5000, 100 * 2 ** attempt) * (0.5 + Math.random() / 2);
      log.warn({ label, attempt, error: error.message }, 'service unavailable, retrying');
      await sleep(delay, null, { signal });
    }
  }
}
