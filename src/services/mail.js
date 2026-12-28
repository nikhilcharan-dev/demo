import nodemailer from 'nodemailer';
import { request } from 'undici';
import { config } from '../shared/config.js';
import { transient } from '../shared/errors.js';

export function createMailer() {
  const smtp = nodemailer.createTransport({
    pool: true, host: config.smtp.host, port: config.smtp.port, ignoreTLS: true,
    maxConnections: config.smtp.connections, maxMessages: Infinity,
    // Every step is cut off well before a claim runs out, so a slow worker cannot send late.
    connectionTimeout: 5_000, greetingTimeout: 5_000, socketTimeout: 10_000,
  });
  return {
    send: (message) => smtp.sendMail(message),

    /** Asks the mail server's search API, as offered by Mailpit, whether it has this email. */
    async wasAccepted(messageId) {
      const query = encodeURIComponent(`message-id:"${messageId.replace(/[<>]/g, '')}"`);
      const { statusCode, body } = await request(`${config.smtp.apiUrl}/api/v1/search?query=${query}&limit=1`, { headersTimeout: 10_000, bodyTimeout: 10_000 });
      if (statusCode !== 200) {
        await body.dump();
        throw transient(`Mail search answered ${statusCode}`);
      }
      const { messages_count: count } = await body.json();
      if (!Number.isInteger(count)) throw new Error('Mail search sent an unknown answer');
      return count > 0;
    },
    close: () => smtp.close(),
  };
}

/** Lets a limited number of tasks run at once. */
export function createLimiter(limit) {
  let running = 0;
  const waiting = [];
  return async (task) => {
    if (running >= limit) await new Promise((resolve) => { waiting.push(resolve); });
    else running++;
    try {
      return await task();
    } finally {
      // The place is handed over directly, so the count stays right.
      if (waiting.length > 0) waiting.shift()();
      else running--;
    }
  };
}
