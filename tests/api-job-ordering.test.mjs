import assert from 'node:assert/strict';
import test from 'node:test';
import { AirflowApiServer, createSqliteMetadataStore } from '../dist/index.js';

test('job ordering handles every supported field and nullable dates', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
  const now = new Date();
  try {
    for (const [index, component] of ['scheduler', 'triggerer', 'dag_processor'].entries()) {
      await store.heartbeatComponent({ instanceId: component, component, hostname: 'host-' + index,
        heartbeatAt: new Date(+now + index) });
    }
    await store.stopComponentHeartbeat('triggerer', new Date(+now + 10));
    const fields = ['id', 'dag_id', 'state', 'job_type', 'start_date', 'end_date', 'latest_heartbeat',
      'executor_class', 'hostname', 'unixname'];
    for (const field of fields) {
      for (const direction of ['', '-']) {
        const response = await api.app.inject({ method: 'GET',
          url: '/api/v2/jobs?order_by=' + direction + field, headers: { authorization: 'Bearer test' } });
        assert.equal(response.statusCode, 200, field + ': ' + response.body);
        const jobs = response.json().jobs;
        assert.equal(jobs.length, 3);
        const values = jobs.map((job) => job[field]);
        const ordered = [...values].sort((left, right) => {
          if (left === right) return 0;
          if (left === null) return direction ? -1 : 1;
          if (right === null) return direction ? 1 : -1;
          const comparison = typeof left === 'number' ? left - right : String(left).localeCompare(String(right));
          return direction ? -comparison : comparison;
        });
        assert.deepEqual(values, ordered, direction + field);
      }
    }
  } finally { await api.close(); await store.close(); }
});

test('job ordering places running jobs after completed jobs in ascending order', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
  const now = new Date();
  try {
    await store.heartbeatComponent({ instanceId: 'completed', component: 'scheduler', hostname: 'host-a', heartbeatAt: now });
    await store.stopComponentHeartbeat('completed', new Date(+now + 1));
    await store.heartbeatComponent({ instanceId: 'running', component: 'triggerer', hostname: 'host-b',
      heartbeatAt: new Date(+now + 2) });
    for (const [order, states] of [['end_date', ['success', 'running']], ['-end_date', ['running', 'success']]]) {
      const response = await api.app.inject({ method: 'GET', url: '/api/v2/jobs?order_by=' + order,
        headers: { authorization: 'Bearer test' } });
      assert.equal(response.statusCode, 200, response.body);
      const jobs = response.json().jobs;
      assert.deepEqual(jobs.map((job) => job.state), states);
      assert.equal(jobs.find((job) => job.state === 'running').end_date, null);
      assert.ok(jobs.find((job) => job.state === 'success').end_date);
    }
  } finally { await api.close(); await store.close(); }
});
