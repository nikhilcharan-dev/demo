import { createGateway, settle } from '../services/gateway.js';
import { consumeJobs } from '../services/rabbit.js';
import { TOPICS } from '../services/topology.js';

export async function runCharge({ producer, signal }) {
  const gateway = createGateway();
  try {
    await consumeJobs({
      job: 'payment.charge',
      prefetch: 8,
      signal,
      async handle(items) {
        const { done, failures } = await settle(items, gateway.charge);
        if (done.length > 0) {
          await producer.send(TOPICS.status, done.map(({ item, value }) => ({
            key: item.paymentId,
            value: { paymentId: item.paymentId, tenantId: item.tenantId, source: 'charge', ...value },
          })));
        }
        return failures;
      },
    });
  } finally {
    await gateway.close();
  }
}
