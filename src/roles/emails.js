import nodemailer from 'nodemailer';
import { Batcher } from '../shared/batching.js';
import { config } from '../shared/config.js';
import { retryTransient } from '../shared/errors.js';
import { settle } from '../services/gateway.js';
import { INVOICE_COLUMNS, INVOICE_JOINS, createInvoiceRenderer, toInvoice } from '../invoices/invoices.js';
import { formatMoney } from '../domain/money.js';
import { consumeJobs } from '../services/rabbit.js';

const LOAD = {
  name: 'emails-load',
  text: `
    select wanted.template, p.status, sent.payment_id is not null as sent, ${INVOICE_COLUMNS}
    from unnest($1::uuid[], $2::uuid[], $3::text[]) as wanted(tenant_id, id, template)
    cross join lateral (select * from payments where tenant_id = wanted.tenant_id and id = wanted.id limit 1) p
    ${INVOICE_JOINS}
    left join lateral (
      select payment_id from emails_sent
      where tenant_id = wanted.tenant_id and payment_id = wanted.id and template = wanted.template limit 1) sent on true`,
};
const RECORD = {
  name: 'emails-record',
  text: `insert into emails_sent (tenant_id, payment_id, template)
    select * from unnest($1::uuid[], $2::uuid[], $3::text[]) as t(a, b, c) order by a, b, c on conflict do nothing`,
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
  // Recorded right after sending, a few at a time: a crash can repeat only those few emails.
  // An outage repeats only this insert. Failing the job would send the email again.
  const record = new Batcher((rows) => retryTransient(() => pool.query({
    ...RECORD, values: [rows.map((r) => r.tenant_id), rows.map((r) => r.payment_id), rows.map((r) => r.template)],
  }), signal, 'emails'), { maxItems: 50, lingerMs: 20 });

  async function send(row) {
    if (!row) throw new Error('payment not found');
    if (row.sent) return;
    // The job may have waited until after the payment was settled.
    if (row.template === 'payment-pending' && row.status !== 'PENDING') return;
    const { subject, text } = TEMPLATES[row.template](row, formatMoney(row.amount_minor, row.currency));
    const attachments = [];
    if (row.template === 'invoice') {
      if (!row.invoice_no) throw new Error('invoice not found');
      const invoice = toInvoice(row);
      attachments.push({ filename: `${invoice.number}.pdf`, content: await renderer.render(invoice), contentType: 'application/pdf' });
    }
    await mail.sendMail({
      from: { name: row.tenant_name, address: config.smtp.from },
      to: { name: row.customer_name, address: row.customer_email },
      messageId: `<${row.payment_id}.${row.template}@demo.example>`,
      subject, text, attachments,
    });
    await record.add(row);
  }

  return async (items) => {
    const { rows } = await pool.query({ ...LOAD, values: [items.map((i) => i.tenantId), items.map((i) => i.paymentId), items.map((i) => i.template)] });
    const byKey = new Map(rows.map((row) => [`${row.payment_id}/${row.template}`, row]));
    const { failures } = await settle(items, (item) => send(byKey.get(`${item.paymentId}/${item.template}`)));
    return failures;
  };
}

export async function runEmails({ pool, signal }) {
  const mail = nodemailer.createTransport({
    pool: true, host: config.smtp.host, port: config.smtp.port, ignoreTLS: true,
    maxConnections: config.smtp.connections, maxMessages: Infinity,
  });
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
