// Runs on a worker thread, so drawing a PDF never blocks the event loop.
import PDFDocument from 'pdfkit';
import { move } from 'piscina';
import { formatMoney } from '../domain/money.js';

const date = (value) => new Date(value).toISOString().slice(0, 10);

export default async function renderInvoice(invoice) {
  const issued = new Date(invoice.issuedAt);
  const doc = new PDFDocument({ size: 'A4', margin: 56, info: { Title: `Invoice ${invoice.number}`, CreationDate: issued } });
  const chunks = [];
  doc.on('data', (part) => chunks.push(part));
  const finished = new Promise((resolve, reject) => doc.on('end', resolve).on('error', reject));

  doc.font('Helvetica-Bold').fontSize(20).text(invoice.tenantName);
  doc.font('Helvetica').fontSize(11).fillColor('#555').text(`Invoice ${invoice.number}`).text(`Issued ${date(issued)}`);
  doc.moveDown(2).fillColor('#000').text('Billed to').font('Helvetica-Bold').text(invoice.customerName);
  doc.font('Helvetica').text(invoice.customerEmail).moveDown(2);

  const y = doc.y;
  doc.font('Helvetica-Bold').text('Description', 56, y).text('Amount', 400, y, { width: 139, align: 'right' });
  doc.moveTo(56, y + 18).lineTo(539, y + 18).strokeColor('#999').stroke();
  doc.font('Helvetica').text(`${invoice.planName} plan, ${date(invoice.startsAt)} to ${date(invoice.endsAt)}`, 56, y + 28, { width: 330 });
  const amount = formatMoney(invoice.amountMinor, invoice.currency);
  doc.text(amount, 400, y + 28, { width: 139, align: 'right' });
  doc.moveTo(56, y + 64).lineTo(539, y + 64).stroke();
  doc.font('Helvetica-Bold').text('Total paid', 56, y + 74).text(amount, 400, y + 74, { width: 139, align: 'right' });
  doc.font('Helvetica').fontSize(9).fillColor('#777').text(`Payment reference ${invoice.paymentId}`, 56, y + 120);
  doc.end();
  await finished;
  // Copied out of Node's shared buffer pool, so it can be handed over instead of cloned.
  return move(new Uint8Array(Buffer.concat(chunks)));
}
