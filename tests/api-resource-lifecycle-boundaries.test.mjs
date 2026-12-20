import assert from 'node:assert/strict';
import test from 'node:test';
import { AirflowApiServer, asset, createSqliteMetadataStore, DAG, LocalExecutor, task } from '../dist/index.js';

test('mapped task and XCom routes preserve selection and report missing entries', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
  const request = async (method, path, payload, status = 200) => {
    const response = await api.app.inject({ method, url: '/api/v2/dags/' + path,
      headers: { authorization: 'Bearer test' }, ...(payload === undefined ? {} : { payload }) });
    assert.equal(response.statusCode, status, method + ' ' + path + ': ' + response.body);
    return response.body ? response.json() : null;
  };
  const run = 'lifecycle/dagRuns/run';
  const tasks = run + '/taskInstances';
  const mapped = task('mapped', (_, { value }) => value).expand({ value: [1, 2] });
  try {
    await new LocalExecutor({ metadataStore: store }).run(new DAG({ dagId: 'lifecycle', tasks: [mapped] }), { runId: 'run' });
    const preview = await request('PATCH', tasks + '/mapped/0/dry_run', { note: 'Review' });
    assert.equal(preview.total_entries, 1);
    assert.equal((await store.getTaskInstance('lifecycle', 'run', 'mapped', 0)).note, null);
    await request('PATCH', tasks + '/mapped/0', { note: 'Review' });
    assert.equal((await store.getTaskInstance('lifecycle', 'run', 'mapped', 0)).note, 'Review');
    await request('PATCH', tasks + '/mapped/invalid/dry_run', { note: 'Review' }, 400);
    await request('PATCH', tasks + '/missing/0', { note: 'Review' }, 404);
    assert.equal((await request('GET', tasks + '/mapped/0/tries')).total_entries, 1);

    const entries = tasks + '/mapped/xcomEntries';
    await request('POST', entries, { key: '_airflow_loop_state', value: 1, map_index: 0 }, 400);
    await request('POST', entries, { key: 'reserved', value: { __type: 'internal' }, map_index: 0 }, 422);
    await request('POST', entries, { key: 'missing', value: 1, map_index: 99 }, 404);
    await request('POST', entries, { key: 'review', value: 1, map_index: 0 }, 201);
    await request('POST', entries, { key: 'review', value: 2, map_index: 0 }, 409);
    const item = entries + '/review';
    await request('PATCH', entries + '/_airflow_loop_state', { value: 1 }, 400);
    await request('PATCH', item, { value: { __type: 'internal' }, map_index: 0 }, 422);
    await request('PATCH', entries + '/missing', { value: 1 }, 404);
    await request('GET', entries + '/missing', undefined, 404);
    await request('PATCH', item, { value: 3, map_index: 0 });
    assert.equal((await request('GET', item + '?map_index=0')).value, 3);
    await request('DELETE', item + '?map_index=0', undefined, 204);
    await request('DELETE', item + '?map_index=0', undefined, 404);
    await request('GET', 'lifecycle/dagRuns/missing', undefined, 404);
    await request('DELETE', 'lifecycle/dagRuns/missing', undefined, 404);
    const current = await store.getDagRun('lifecycle', 'run');
    await store.recordDagRunState({ ...current, state: 'running', endDate: null }, {
      type: 'dag_run_state', dagId: 'lifecycle', runId: 'run', state: 'running', timestamp: new Date(),
    });
    await request('DELETE', 'lifecycle/dagRuns/run', undefined, 409);
  } finally { await api.close(); await store.close(); }
});

test('asset event creation and component job ordering handle empty and mixed records', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
  const request = async (method, path, payload, status = 200) => {
    const response = await api.app.inject({ method, url: '/api/v2/' + path,
      headers: { authorization: 'Bearer test' }, ...(payload === undefined ? {} : { payload }) });
    assert.equal(response.statusCode, status, method + ' ' + path + ': ' + response.body);
    return response.body ? response.json() : null;
  };
  try {
    await store.registerAssets([asset('test://events').toDefinition()]);
    await request('POST', 'assets/events', { asset_id: 99999 }, 404);
    const assetId = (await store.getAssetRecordByUri('test://events')).assetId;
    const created = await request('POST', 'assets/events', { asset_id: assetId, extra: { source: 'manual' } });
    assert.equal(created.extra.source, 'manual');
    await request('GET', 'assets/invalid/queuedEvents', undefined, 400);
    await request('DELETE', 'dags/missing/assets/queuedEvents', undefined, 404);
    await request('DELETE', 'dags/missing/assets/99999/queuedEvents', undefined, 404);
    const now = new Date();
    for (const [instanceId, component, hostname] of [
      ['one', 'scheduler', 'alpha'], ['two', 'triggerer', 'beta'], ['three', 'dag_processor', 'gamma'],
    ]) await store.heartbeatComponent({ instanceId, component, hostname, heartbeatAt: now });
    await store.stopComponentHeartbeat('two', new Date(+now + 1));
    for (const order of ['end_date', '-end_date', 'hostname', '-hostname', 'start_date']) {
      const jobs = await request('GET', 'jobs?order_by=' + order);
      assert.equal(jobs.total_entries, 3);
      if (order === 'end_date') assert.equal(jobs.jobs[0].hostname, 'beta');
      if (order === '-end_date') assert.equal(jobs.jobs[2].hostname, 'beta');
    }
  } finally { await api.close(); await store.close(); }
});
