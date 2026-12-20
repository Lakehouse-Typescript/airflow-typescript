import assert from 'node:assert/strict';
import test from 'node:test';
import { AirflowApiServer, createSqliteMetadataStore, DAG, LocalExecutor, task } from '../dist/index.js';

test('DAG run filters accept supported values and report invalid values', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
  const get = async (path, status = 200) => {
    const response = await api.app.inject({ method: 'GET', url: '/api/v2/' + path,
      headers: { authorization: 'Bearer test' } });
    assert.equal(response.statusCode, status, path + ': ' + response.body);
    return response.json();
  };
  try {
    const dag = new DAG({ dagId: 'filters', tasks: [task('mapped', (_, args) => args.value)
      .expand({ value: [1, 2, 3] })] });
    const executor = new LocalExecutor({ metadataStore: store });
    await executor.run(dag, { runId: 'first' });
    await executor.run(dag, { runId: 'second' });
    assert.equal((await get('dags/filters/dagRuns?state=success&run_type=manual&dag_version=1')).total_entries, 2);
    assert.equal((await get('dags/filters/dagRuns?state=none')).total_entries, 0);
    assert.equal((await get('dags/filters/dagRuns?run_type=none')).total_entries, 0);
    for (const [query, message] of [['state=unknown', /state/], ['run_type=unknown', /run_type/],
      ['dag_version=0', /dag_version/], ['dag_version=1.5', /dag_version/]]) {
      assert.match((await get('dags/filters/dagRuns?' + query, 400)).detail, message);
    }
    const mapped = 'dags/filters/dagRuns/first/taskInstances/mapped/listMapped';
    await get(mapped + '?region_index=1', 400);
    await get(mapped.replace('/first/', '/missing/'), 404);
    await get(mapped + '?state=unknown', 422);
    assert.match((await get(mapped + '?start_date_gte=2016-12-31T23:59:60Z', 400)).detail, /start_date_gte/);
    const page = await get(mapped + '?state=success&order_by=-map_index&limit=2');
    assert.deepEqual(page.task_instances.map((item) => item.map_index), [2, 1]);
    assert.equal((await get(mapped + '?state=no_status')).total_entries, 0);
  } finally { await api.close(); await store.close(); }
});

test('job sorting and filters handle running and completed components', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
  const get = async (query, status = 200) => {
    const response = await api.app.inject({ method: 'GET', url: '/api/v2/jobs?' + query,
      headers: { authorization: 'Bearer test' } });
    assert.equal(response.statusCode, status, response.body);
    return response.json();
  };
  const now = new Date();
  try {
    await store.heartbeatComponent({ instanceId: 'running', component: 'scheduler', hostname: 'current', heartbeatAt: now });
    await store.heartbeatComponent({ instanceId: 'stopped', component: 'triggerer', hostname: 'old',
      heartbeatAt: new Date(+now - 1000) });
    await store.stopComponentHeartbeat('stopped', now);
    for (const order of ['end_date', '-end_date']) {
      const jobs = (await get('order_by=' + order)).jobs;
      assert.equal(jobs.length, 2);
      assert.equal(jobs[0].state, order.startsWith('-') ? 'running' : 'success');
    }
    assert.equal((await get('is_alive=true&order_by=-start_date')).total_entries, 1);
    assert.equal((await get('end_date_gte=' + encodeURIComponent(now.toISOString()))).total_entries, 1);
    assert.equal((await get('teams=analytics')).total_entries, 0);
    await get('order_by=unknown', 400);
    assert.match((await get('start_date_gte=2016-12-31T23:59:60Z', 400)).detail, /start_date_gte/);
  } finally { await api.close(); await store.close(); }
});
