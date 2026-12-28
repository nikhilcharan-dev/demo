import { Batcher } from '../shared/batching.js';
import { config } from '../shared/config.js';
import { retryTransient } from '../shared/errors.js';
import { claimEmails, markSent, releaseEmail, sendOnce } from '../services/email-claims.js';
import { settle } from '../services/gateway.js';
import { createLimiter, createMailer } from '../services/mail.js';
import { INVOICE_COLUMNS, INVOICE_JOINS, createInvoiceRenderer, toInvoice } from '../invoices/invoices.js';
import { formatMoney } from '../domain/money.js';
import { consumeJobs } from '../services/rabbit.js';

const LOAD = {
  name: 'emails-load',
  text: `
    select wanted.template, p.status, sent.status = 'sent' as sent, sent.status = 'sending' as claimed, ${INVOICE_COLUMNS}
    from unnest($1::uuid[], $2::uuid[], $3::text[]) as wanted(tenant_id, id, template)
    cross join lateral (select * from payments where tenant_id = wanted.tenant_id and id = wanted.id limit 1) p
    ${INVOICE_JOINS}
    left join lateral (
      select status from emails_sent
      where tenant_id = wanted.tenant_id and payment_id = wanted.id and template = wanted.template limit 1) sent on true`,
};
const TEMPLATES = {
  invoice: (row, amount) => ({
    subject: `Your ${row.plan_name} subscription is active`,
    text: `Hello ${row.customer_name},\n\nWe received your payment of ${amount}. Your ${row.plan_name} subscription is active until ${row.ends_at.toISOString().slice(0, 10)}.\n\nYour invoice is attached.\n\n${row.tenant_name}`,
  }),
  'payment-failed': (row, amount) => ({
    subject: 'Your payment did not go through',
    text: `Hello ${row.customer_name},\n\nYour payment of ${amount} for the ${row.plan_name} plan failed: ${row.failure_reason ?? 'declined'}. Your subscription has not started.\n\n${row.tenant_name}`,
  }),
  'payment-pending': (row, amount) => ({
    subject: 'Your payment is being confirmed',
    text: `Hello ${row.customer_name},\n\nYour payment of ${amount} for the ${row.plan_name} plan is still pending. We will email you when it is confirmed.\n\n${row.tenant_name}`,
  }),
};

/** Returns handle(items), which sends the emails and returns [{ item, error }] for the failed ones. */
export function createEmailHandler({ pool, mail, renderer, signal }) {
  // Claim only what can be sent right away: a claim must not grow old in a queue.
  const limit = createLimiter(config.smtp.connections * 2);
  const claims = new Batcher((rows) => claimEmails(pool, rows), { maxItems: 50, lingerMs: 3 });
  // After an outage only this update is repeated, not the email.
  const sent = new Batcher((rows) => retryTransient(() => markSent(pool, rows), signal, 'emails'), { maxItems: 50, lingerMs: 20 });

  async function send(row) {
    if (!row) throw new Error('payment not found');
    if (row.sent) return;
    // The job may have waited until after the payment was settled.
    const wanted = row.template !== 'payment-pending' || row.status === 'PENDING';
    if (!wanted && !row.claimed) return;
    const { subject, text } = TEMPLATES[row.template](row, formatMoney(row.amount_minor, row.currency));
    const attachments = [];
    if (row.template === 'invoice') {
      if (!row.invoice_no) throw new Error('invoice not found');
      const invoice = toInvoice(row);
      attachments.push({ filename: `${invoice.number}.pdf`, content: await renderer.render(invoice), contentType: 'application/pdf' });
    }
    const messageId = `<${row.payment_id}.${row.template}@demo.example>`;
    const accepted = await limit(() => sendOnce({
      wanted,
      claim: () => claims.add(row),
      wasAccepted: () => mail.wasAccepted(messageId),
      send: () => mail.send({
        from: { name: row.tenant_name, address: config.smtp.from },
        to: { name: row.customer_name, address: row.customer_email },
        messageId, subject, text, attachments,
      }),
      release: () => releaseEmail(pool, row),
    }));
    // Outside the limit: waiting for Postgres must not keep the next email from being sent.
    if (accepted) await sent.add(row);
  }

  return async (items) => {
    const { rows } = await pool.query({ ...LOAD, values: [items.map((i) => i.tenantId), items.map((i) => i.paymentId), items.map((i) => i.template)] });
    const byKey = new Map(rows.map((row) => [`${row.payment_id}/${row.template}`, row]));
    const { failures } = await settle(items, (item) => send(byKey.get(`${item.paymentId}/${item.template}`)));
    return failures;
  };
}

export async function runEmails({ pool, signal }) {
  const mail = createMailer();
  const renderer = createInvoiceRenderer({ maxThreads: 2 });
  try {
    await consumeJobs({
      job: 'email.send',
      prefetch: 4,
      signal,
      handle: createEmailHandler({ pool, mail, renderer, signal }),
    });
  } finally {
    mail.close();
    await renderer.close();
  }
}
