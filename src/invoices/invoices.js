import { Piscina } from 'piscina';
import { transient } from '../shared/errors.js';

/** The invoice row never changes, so the PDF is drawn when needed instead of being stored. */
export const INVOICE_COLUMNS = `
  t.name as tenant_name, t.slug as tenant_slug, pl.name as plan_name,
  p.tenant_id, p.id as payment_id, p.customer_name, p.customer_email, p.failure_reason,
  p.amount_minor, p.currency, i.invoice_no, i.issued_at, s.starts_at, s.ends_at`;

export const INVOICE_JOINS = `
  join tenants t on t.id = p.tenant_id
  join plans pl on pl.tenant_id = p.tenant_id and pl.id = p.plan_id
  left join lateral (
    select starts_at, ends_at from subscriptions where tenant_id = p.tenant_id and payment_id = p.id limit 1) s on true
  left join lateral (
    select invoice_no, issued_at from invoices where tenant_id = p.tenant_id and payment_id = p.id limit 1) i on true`;

export const toInvoice = (row) => ({
  number: `${row.tenant_slug.toUpperCase()}-${String(row.invoice_no).padStart(6, '0')}`,
  tenantName: row.tenant_name,
  customerName: row.customer_name,
  customerEmail: row.customer_email,
  planName: row.plan_name,
  paymentId: row.payment_id,
  amountMinor: Number(row.amount_minor),
  currency: row.currency,
  issuedAt: row.issued_at,
  startsAt: row.starts_at,
  endsAt: row.ends_at,
});

export function createInvoiceRenderer({ maxThreads, maxQueue = Infinity }) {
  const pool = new Piscina({
    filename: new URL('./pdf-worker.js', import.meta.url).href,
    minThreads: 1,
    maxThreads,
    maxQueue,
    idleTimeout: 30_000,
    resourceLimits: { maxOldGenerationSizeMb: 128 },
  });
  return {
    async render(invoice) {
      if (pool.queueSize >= maxQueue) throw transient('Too many invoices at once');
      return Buffer.from(await pool.run(invoice));
    },
    close: () => pool.close(),
  };
}
