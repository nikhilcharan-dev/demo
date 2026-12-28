import { hash } from 'node:crypto';

export const sha256 = (value) => hash('sha256', value, 'buffer');

/**
 * The same tenant and idempotency key always give the same payment ID, so a repeated request is
 * recognised by the primary key alone, with no lookup.
 */
export function paymentIdFor(tenantId, idempotencyKey) {
  const bytes = sha256(`${tenantId}\0${idempotencyKey}`).subarray(0, 16);
  bytes[6] = (bytes[6] & 0x0f) | 0x80; // UUID version 8: application-defined
  bytes[8] = (bytes[8] & 0x3f) | 0x80;
  const hex = bytes.toString('hex');
  return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20)}`;
}
