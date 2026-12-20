import assert from 'node:assert/strict';
import test from 'node:test';
import { AirflowApiServer, asset, createSqliteMetadataStore, DAG, externalTaskMarker, LocalExecutor, task } from '../dist/index.js';

test('API routes preserve validation errors and propagate unexpected storage failures', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const output = asset('test://failure_contract');
  const dag = new DAG({ dagId: 'failure_contract', tasks: [task('publish', () => 1, { outlets: [output] })] });
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
  const originals = new Map();
  try {
    await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    const { assetId } = await store.getAssetRecordByUri(output.uri);
    const routes = [
      ['listAssetEventRecords', 'GET', 'assets/events'],
      ['listQueuedAssetEvents', 'GET', `assets/${assetId}/queuedEvents`],
      ['deleteQueuedAssetEvents', 'DELETE', `assets/${assetId}/queuedEvents`],
      ['listQueuedAssetEvents', 'GET', 'dags/failure_contract/assets/queuedEvents'],
      ['deleteQueuedAssetEvents', 'DELETE', 'dags/failure_contract/assets/queuedEvents'],
      ['getQueuedAssetEvent', 'GET', `dags/failure_contract/assets/${assetId}/queuedEvents`],
      ['deleteQueuedAssetEvents', 'DELETE', `dags/failure_contract/assets/${assetId}/queuedEvents`],
      ['listEventLogs', 'GET', 'eventLogs'],
      ['listDagRunBatchRecords', 'GET', 'dags/failure_contract/dagRuns'],
      ['listDagRunBatchRecords', 'POST', 'dags/~/dagRuns/list', {}],
      ['countTaskInstancesBatch', 'POST', 'dags/~/dagRuns/~/taskInstances/list', { page_limit: 0 }],
      ['listTaskInstancesBatch', 'GET', 'dags/~/dagRuns/~/taskInstances'],
    ];
    for (const [method, verb, path, payload] of routes) {
      if (!originals.has(method)) originals.set(method, store[method]);
      for (const [error, status] of [[new RangeError('Invalid range'), 400], [new Error('Storage unavailable'), 500]]) {
        let calls = 0;
        store[method] = async () => { calls++; throw error; };
        const response = await api.app.inject({ method: verb, url: '/api/v2/' + path,
          headers: { authorization: 'Bearer test' }, ...(payload === undefined ? {} : { payload }) });
        assert.equal(calls, 1, method + ': ' + path + ': ' + response.body);
        assert.equal(response.statusCode, status, method + ': ' + path + ': ' + response.body);
        assert.equal(response.json().detail ?? response.json().message, error.message);
      }
      store[method] = originals.get(method);
    }

    originals.set('setAssetStateStoreEntry', store.setAssetStateStoreEntry);
    for (const [error, status] of [[new TypeError('Invalid state'), 422], [new Error('Storage unavailable'), 500]]) {
      store.setAssetStateStoreEntry = async () => { throw error; };
      const response = await api.app.inject({ method: 'PUT', url: `/api/v2/assets/${assetId}/state-store/key`,
        headers: { authorization: 'Bearer test' }, payload: { value: 1 } });
      assert.equal(response.statusCode, status, response.body);
      assert.equal(response.json().detail ?? response.json().message, error.message);
    }
  } finally {
    for (const [method, original] of originals) store[method] = original;
    await api.close();
    await store.close();
  }
});

test('backfill routes distinguish validation and storage failures', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
  const originals = new Map();
  const body = { dag_id: 'backfill_errors', from_date: '2026-01-03T00:00:00Z', to_date: '2026-01-03T00:00:00Z' };
  const request = async (verb, path, payload, status) => {
    const response = await api.app.inject({ method: verb, url: '/api/v2/' + path,
      headers: { authorization: 'Bearer test' }, ...(payload === undefined ? {} : { payload }) });
    assert.equal(response.statusCode, status, path + ': ' + response.body);
    return response.json();
  };
  const fail = async (method, verb, path, payload, validationStatus) => {
    originals.set(method, store[method]);
    for (const [error, status] of [[new RangeError('Invalid range'), validationStatus], [new Error('Storage unavailable'), 500]]) {
      let calls = 0;
      store[method] = async () => { calls++; throw error; };
      const response = await request(verb, path, payload, status);
      assert.equal(calls, 1, method);
      assert.equal(response.detail ?? response.message, error.message);
    }
    store[method] = originals.get(method);
  };
  try {
    const dag = new DAG({ dagId: body.dag_id, schedule: '@daily', startDate: new Date('2026-01-01T00:00:00Z'),
      tasks: [task('work', () => 1)] });
    await store.saveDagDefinition(dag.toDefinition());
    await fail('listComponentJobs', 'GET', 'jobs', undefined, 500);
    await fail('listBackfills', 'GET', 'backfills?dag_id=' + dag.dagId, undefined, 400);
    await fail('previewBackfill', 'POST', 'backfills/dry_run', body, 400);
    await fail('createBackfill', 'POST', 'backfills', body, 400);
    const created = await request('POST', 'backfills', body, 200);
    await fail('listBackfillDagRunRecords', 'GET', 'backfills/' + created.id + '/dag_runs', undefined, 400);
    await fail('cancelBackfill', 'PUT', 'backfills/' + created.id + '/cancel', undefined, 500);
  } finally {
    for (const [method, original] of originals) store[method] = original;
    await api.close();
    await store.close();
  }
});

test('run, asset and task routes preserve storage error responses', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const output = asset('test://route_failure');
  const dag = new DAG({ dagId: 'route_failure', isPausedUponCreation: false,
    tasks: [task('publish', () => 1, { outlets: [output] })] });
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
  const originals = new Map();
  try {
    await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    const { assetId } = await store.getAssetRecordByUri(output.uri);
    const routes = [
      ['getAssetRecord', 'POST', `assets/${assetId}/materialize`, {}, 400],
      ['createAssetEvent', 'POST', 'assets/events', { asset_id: assetId }, 400],
      ['listHITLDetails', 'GET', 'dags/route_failure/dagRuns/run/hitlDetails', undefined, 400],
      ['tryCreateDagRun', 'POST', 'dags/route_failure/dagRuns', { dag_run_id: 'another', logical_date: null }, 500],
      ['getDagDefinitionRecord', 'PATCH', 'dags/route_failure/dagRuns/run/taskInstances/publish', { note: 'x' }, 500],
      ['getDagDefinitionRecord', 'PATCH', 'dags/route_failure/dagRuns/run/taskInstances/publish/dry_run', { note: 'x' }, 500],
    ];
    for (const [method, verb, path, payload, validationStatus] of routes) {
      if (!originals.has(method)) originals.set(method, store[method]);
      for (const [error, status] of [[new TypeError('Invalid input'), validationStatus], [new Error('Storage unavailable'), 500]]) {
        let calls = 0;
        store[method] = async () => { calls++; throw error; };
        const response = await api.app.inject({ method: verb, url: '/api/v2/' + path,
          headers: { authorization: 'Bearer test' }, ...(payload === undefined ? {} : { payload }) });
        assert.equal(calls, 1, method + ': ' + response.body);
        assert.equal(response.statusCode, status, path + ': ' + response.body);
      }
      store[method] = originals.get(method);
    }
    assert.equal((await store.getTaskInstance(dag.dagId, 'run', 'publish')).note, null);
  } finally {
    for (const [method, original] of originals) store[method] = original;
    await api.close();
    await store.close();
  }
});

test('bulk task updates and dependent clear previews report storage outages without changing tasks', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
  const executor = new LocalExecutor({ metadataStore: store });
  const date = new Date('2026-01-01T00:00:00Z');
  const originals = new Map();
  const fail = async (method, verb, path, payload) => {
    originals.set(method, store[method]);
    let calls = 0;
    store[method] = async () => { calls++; throw new Error('Storage unavailable'); };
    const response = await api.app.inject({ method: verb, url: '/api/v2/' + path,
      headers: { authorization: 'Bearer test' }, ...(payload === undefined ? {} : { payload }) });
    assert.equal(calls, 1, method + ': ' + response.body);
    assert.equal(response.statusCode, 500, response.body);
    assert.equal(response.json().message, 'Storage unavailable');
    store[method] = originals.get(method);
  };
  try {
    const target = new DAG({ dagId: 'clear_target', tasks: [task('work', () => 1)] });
    const source = new DAG({ dagId: 'clear_source', tasks: [
      externalTaskMarker('marker', { externalDagId: 'clear_target', externalTaskId: 'work', logicalDate: date }),
    ] });
    for (const dag of [target, source]) await executor.run(dag, { runId: 'run', logicalDate: date });
    await fail('patchTaskInstances', 'PATCH', 'dags/clear_source/dagRuns/run/taskInstances', {
      actions: [{ action: 'update', entities: [{ task_id: 'marker', note: 'Review' }] }],
    });
    await fail('listDagRunRecordsForLogicalDate', 'POST', 'dags/clear_source/clearTaskInstances', {
      dag_run_id: 'run', task_ids: ['marker'], only_failed: false, include_dependent_dags: true, dry_run: true,
    });
    await fail('initialize', 'GET', 'triggers');
    assert.equal((await store.getTaskInstance('clear_source', 'run', 'marker')).note, null);
    assert.equal((await store.getTaskInstance('clear_target', 'run', 'work')).state, 'success');
  } finally {
    for (const [method, original] of originals) store[method] = original;
    await api.close();
    await store.close();
  }
});
