import { DAG, task } from '../dist/index.js';

const fetchOrders = task('fetch_orders', async () => [
  { orderId: 'a', total: 12 },
  { orderId: 'b', total: 18 },
  { orderId: 'c', total: 25 },
]);

const summarize = task('summarize', ({ xcom }) => {
  const orders = xcom.pull('fetch_orders') ?? [];
  return orders.reduce((total, order) => total + order.total, 0);
}).dependsOn(fetchOrders);

export const orders = new DAG({
  dagId: 'orders',
  description: 'Summarize incoming orders.',
  tasks: [fetchOrders, summarize],
  tags: ['example'],
});
