import assert from 'node:assert/strict';
import test from 'node:test';
import {
  AirflowApiServer,
  createSqliteMetadataStore,
  DAG,
  SchedulerService,
  task,
} from '../dist/index.js';

test('API-triggered runs retain a null logical date through scheduling', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const dag = new DAG({ dagId: 'api_orders', tasks: [task('hello', () => 'world')] });
  const scheduler = new SchedulerService({ dags: [dag], metadataStore: store });
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'local-test-token', logger: false });
  const headers = { authorization: 'Bearer local-test-token' };
  try {
    await scheduler.runOnce();
    const created = await api.app.inject({
      method: 'POST',
      url: '/api/v2/dags/api_orders/dagRuns',
      headers,
      payload: { dag_run_id: 'manual-test', logical_date: null, conf: {} },
    });
    assert.equal(created.statusCode, 200, created.body);
    assert.equal(created.json().logical_date, null);
    assert.equal(created.json().data_interval_start, null);
    await scheduler.runOnce();
    await scheduler.stop();
    const fetched = await api.app.inject({
      method: 'GET',
      url: '/api/v2/dags/api_orders/dagRuns/manual-test',
      headers,
    });
    assert.equal(fetched.statusCode, 200, fetched.body);
    assert.equal(fetched.json().state, 'success');
    assert.equal(fetched.json().logical_date, null);
    assert.equal((await store.listTaskInstances('api_orders', 'manual-test'))[0]?.result, 'world');
  } finally {
    await scheduler.stop();
    await api.close();
    await store.close();
  }
});
