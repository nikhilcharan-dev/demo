import { Ajv } from 'ajv';

const uuid = { type: 'string', pattern: '^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$' };
const text = (maxLength) => ({ type: 'string', minLength: 1, maxLength });
// No control characters: these values end up in email headers and documents.
const line = (maxLength) => ({ ...text(maxLength), pattern: '^[^\\u0000-\\u001f\\u007f]+$' });
const emailPart = '[^\\s@<>,;"\\u0000-\\u001f\\u007f]+';
const email = { type: 'string', maxLength: 254, pattern: `^${emailPart}@${emailPart}$` };
export const STATUSES = ['PENDING', 'SUCCESS', 'FAILED'];
export const SOURCES = ['charge', 'webhook', 'recheck'];
const status = { enum: STATUSES };

const object = (properties, optional = []) => ({
  type: 'object',
  additionalProperties: false,
  required: Object.keys(properties).filter((name) => !optional.includes(name)),
  properties,
});

export const paymentBody = object({ planId: line(64), customer: object({ name: line(200), email }) });

export const webhookBody = object({ eventId: line(100), paymentId: uuid, status, reason: line(300) }, ['reason']);

const ajv = new Ajv();

export const isPaymentRequested = ajv.compile(object({
  paymentId: uuid,
  tenantId: uuid,
  tenantSlug: line(100),
  idempotencyKey: line(200),
  requestHash: { type: 'string', pattern: '^[0-9a-f]{64}$' },
  planId: line(64),
  name: line(200),
  email,
  amountMinor: { type: 'integer', minimum: 1 },
  currency: { type: 'string', pattern: '^[A-Z]{3}$' },
  receivedAt: line(40),
}));

export const isPaymentStatus = ajv.compile(object({
  paymentId: uuid,
  tenantId: uuid,
  status,
  source: { enum: SOURCES },
  eventId: line(100),
  reason: line(300),
}, ['eventId', 'reason']));
