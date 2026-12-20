import assert from 'node:assert/strict';
import test from 'node:test';
import { asset, createSqliteMetadataStore, DAG, LocalExecutor, task } from '../dist/index.js';
import { createLocalTaskClientRuntime } from '../dist/executor/local-executor.js';

test('local task lookups prefer environment configuration and fall back to stored values', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const keys = ['AIRFLOW_VAR_COVERAGE_REGION', 'AIRFLOW_CONN_COVERAGE_WAREHOUSE'];
  const previous = keys.map((key) => process.env[key]);
  const runtime = createLocalTaskClientRuntime(store, 'local_lookup', 'run');
  try {
    await store.setVariable('coverage_region', 'stored');
    await store.createConnection({ connectionId: 'coverage_warehouse', connType: 'postgres', host: 'stored.example' });
    process.env[keys[0]] = 'environment';
    process.env[keys[1]] = JSON.stringify({ conn_type: 'postgres', host: 'environment.example' });
    assert.equal(await runtime.getVariable('coverage_region'), 'environment');
    assert.equal((await runtime.getConnection('coverage_warehouse')).host, 'environment.example');
    for (const key of keys) delete process.env[key];
    assert.equal(await runtime.getVariable('coverage_region'), 'stored');
    assert.equal((await runtime.getConnection('coverage_warehouse')).host, 'stored.example');
  } finally {
    keys.forEach((key, index) => {
      if (previous[index] === undefined) delete process.env[key];
      else process.env[key] = previous[index];
    });
    await store.close();
  }
});

test('local task runtime handles missing storage and asset identities', async () => {
  const scope = { dagId: 'local', runId: 'run', taskId: 'work', mapIndex: -1 };
  const name = { kind: 'name', value: 'orders' };
  const uri = { kind: 'uri', value: 'test://orders' };
  const noStore = createLocalTaskClientRuntime(null, scope.dagId, scope.runId);
  assert.equal(await noStore.getVariable('absent_local_variable'), null);
  assert.equal(await noStore.getConnection('absent_local_connection'), null);
  assert.equal(await noStore.getXCom({ ...scope, key: 'missing' }), null);
  await assert.rejects(noStore.setXCom({ ...scope, key: 'missing', value: 1 }), /requires a metadata store/);
  await assert.rejects(noStore.getExternalTaskStates({ dagId: 'source' }), /requires a metadata store/);
  await assert.rejects(noStore.getDagRunState({ dagId: 'source', runId: 'run' }), /requires a metadata store/);
  await assert.rejects(noStore.triggerDagRun({ dagId: 'source' }), /requires a metadata store/);
  await assert.rejects(noStore.setVariable('key', 'value'), /requires a metadata store/);
  await assert.rejects(noStore.deleteVariable('key'), /requires a metadata store/);
  await assert.rejects(noStore.getTaskStateStoreValue(scope, 'key'), /requires a metadata store/);
  await assert.rejects(noStore.hasTaskStateStoreValue(scope, 'key'), /requires a metadata store/);
  await assert.rejects(noStore.setTaskStateStoreValue(scope, 'key', 1, null), /requires a metadata store/);
  await assert.rejects(noStore.deleteTaskStateStoreValue(scope, 'key'), /requires a metadata store/);
  await assert.rejects(noStore.clearTaskStateStore(scope), /requires a metadata store/);
  for (const id of [name, uri]) {
    await assert.rejects(noStore.getAssetStateStoreValue(scope, id, 'key'), /requires a metadata store/);
    await assert.rejects(noStore.hasAssetStateStoreValue(scope, id, 'key'), /requires a metadata store/);
    await assert.rejects(noStore.setAssetStateStoreValue(scope, id, 'key', 1), /requires a metadata store/);
    await assert.rejects(noStore.deleteAssetStateStoreValue(scope, id, 'key'), /requires a metadata store/);
    await assert.rejects(noStore.clearAssetStateStore(scope, id), /requires a metadata store/);
  }

  const store = createSqliteMetadataStore(':memory:');
  try {
    const runtime = createLocalTaskClientRuntime(store, scope.dagId, scope.runId);
    await assert.rejects(runtime.triggerDagRun({ dagId: 'source' }), /active execution lease/);
    assert.equal(await runtime.getDagRunState({ dagId: 'missing', runId: 'run' }), null);
    await assert.rejects(runtime.setXCom({ ...scope, taskId: 'missing', key: 'key', value: 1 }), /not found/);
    await assert.rejects(runtime.setTaskStateStoreValue({ ...scope, taskId: 'missing' }, 'key', 1, null), /not found/);
    await assert.rejects(runtime.getAssetStateStoreValue(scope, name, 'key'), /with name "orders" was not found/);
    await assert.rejects(runtime.hasAssetStateStoreValue(scope, uri, 'key'), /with uri .* was not found/);
    await assert.rejects(runtime.setAssetStateStoreValue(scope, uri, 'key', 1), /with uri .* was not found/);
    await assert.rejects(runtime.deleteAssetStateStoreValue(scope, name, 'key'), /with name .* was not found/);
    await assert.rejects(runtime.clearAssetStateStore(scope, uri), /with uri .* was not found/);
    await store.createAssetEvent({ asset: asset('test://orders', { name: 'orders' }) });
    await new LocalExecutor({ metadataStore: store }).run(new DAG({ dagId: 'local', tasks: [task('work', () => 1)] }), { runId: 'run' });
    assert.deepEqual(await runtime.getAssetStateStoreValue(scope, name, 'key'), { exists: false, value: null });
    await runtime.setAssetStateStoreValue(scope, uri, 'key', { offset: 1 });
    assert.equal(await runtime.hasAssetStateStoreValue(scope, name, 'key'), true);
    assert.deepEqual(await runtime.getAssetStateStoreValue(scope, uri, 'key'), { exists: true, value: { offset: 1 } });
    await runtime.deleteAssetStateStoreValue(scope, name, 'key');
    await runtime.setAssetStateStoreValue(scope, name, 'key', 2);
    await runtime.clearAssetStateStore(scope, uri);
    assert.equal(await runtime.hasAssetStateStoreValue(scope, uri, 'key'), false);
    await assert.rejects(runtime.setAssetStateStoreValue({ ...scope, taskId: 'absent' }, name, 'key', 1), /current task instance was not found/);
  } finally { await store.close(); }
});
