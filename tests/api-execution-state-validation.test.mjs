import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import { AirflowApiServer, asset, createSqliteMetadataStore, DAG, LocalExecutor, task } from '../dist/index.js';

test('execution state stores validate asset selectors, values and lease ownership', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'api', executionApiToken: 'worker', logger: false });
  const saveAsset = store.setTaskAssetStateStoreEntry;
  const saveTask = store.saveTaskWorkloadTaskStateStoreEntry;
  const oldLimit = process.env.AIRFLOW__STATE_STORE__MAX_VALUE_STORAGE_BYTES;
  const workloadId = randomUUID();
  const base = '/api/v2/execution/workloads/' + workloadId;
  const request = async (method, path, token, payload, status) => {
    const response = await api.app.inject({ method, url: path, headers: { authorization: 'Bearer ' + token },
      ...(payload === undefined ? {} : { payload }) });
    assert.equal(response.statusCode, status, method + ' ' + path + ': ' + response.body);
    return response.body ? response.json() : null;
  };
  try {
    const output = asset('test://orders', { name: 'orders' });
    await store.registerAssets([output.toDefinition()]);
    const dag = new DAG({ dagId: 'state_validation', tasks: [task('work', () => 1)] });
    await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    await store.enqueueTaskWorkload({ workloadId, dagId: dag.dagId, runId: 'run', taskId: 'work',
      mapIndex: -1, tryNumber: 1, bundleName: 'bundle', bundleVersion: 'a'.repeat(64), payload: 'payload' });
    store.getDagBundleSnapshot = async () => ({ bundleName: 'bundle' });
    const claim = await request('POST', '/api/v2/execution/workloads/claim', 'worker', { worker_id: 'worker' }, 200);
    const token = claim.leaseToken;
    const assetPath = base + '/asset-state-store';
    const taskPath = base + '/task-state-store';
    await request('GET', assetPath + '?key=cursor&asset_name=orders', 'invalid', undefined, 401);
    await request('GET', assetPath + '?key=cursor', token, undefined, 422);
    await request('GET', assetPath + '?key=cursor&asset_name=missing', token, undefined, 404);
    await request('PUT', assetPath, token, { key: 'cursor', value: 1 }, 422);
    await request('PUT', assetPath, token, { asset_name: 'orders', key: 'cursor', value: 1 }, 204);
    assert.deepEqual(await request('GET', assetPath + '?asset_uri=test%3A%2F%2Forders&key=cursor', token, undefined, 200),
      { exists: true, value: 1 });
    assert.deepEqual(await request('GET', assetPath + '?asset_name=orders&key=cursor&exists_only=true', token, undefined, 200),
      { exists: true });
    await request('PUT', assetPath, 'invalid', { asset_name: 'orders', key: 'cursor', value: 1 }, 401);
    await request('PUT', assetPath, token, { asset_uri: 'test://missing', key: 'cursor', value: 1 }, 404);
    await request('DELETE', assetPath + '?key=cursor', token, undefined, 422);
    await request('DELETE', assetPath + '?asset_name=missing', token, undefined, 404);
    await request('DELETE', assetPath + '?asset_name=orders&key=cursor', token, undefined, 204);
    await request('PUT', assetPath, token, { asset_name: 'orders', key: 'other', value: 2 }, 204);
    await request('DELETE', assetPath + '?asset_name=orders', token, undefined, 204);
    assert.deepEqual(await request('GET', assetPath + '?asset_name=orders&key=other', token, undefined, 200),
      { exists: false, value: null });

    process.env.AIRFLOW__STATE_STORE__MAX_VALUE_STORAGE_BYTES = '4';
    await request('PUT', assetPath, token, { asset_name: 'orders', key: 'large', value: 'long value' }, 422);
    await request('PUT', taskPath, token, { key: 'large', value: 'long value' }, 204);
    await request('PUT', taskPath, 'invalid', { key: 'cursor', value: 1 }, 401);
    store.setTaskAssetStateStoreEntry = async () => { throw new TypeError('Invalid value'); };
    await request('PUT', assetPath, token, { asset_name: 'orders', key: 'cursor', value: 1 }, 422);
    store.setTaskAssetStateStoreEntry = async () => false;
    await request('PUT', assetPath, token, { asset_name: 'orders', key: 'cursor', value: 1 }, 404);
    store.saveTaskWorkloadTaskStateStoreEntry = async () => 'task_instance_not_found';
    await request('PUT', taskPath, token, { key: 'cursor', value: 1 }, 404);
    await request('POST', base + '/release', token, undefined, 204);
    await request('GET', assetPath + '?asset_name=orders&key=cursor', token, undefined, 409);
    await request('PUT', assetPath, token, { asset_name: 'orders', key: 'cursor', value: 1 }, 409);
    await request('DELETE', assetPath + '?asset_name=orders', token, undefined, 409);
  } finally {
    store.setTaskAssetStateStoreEntry = saveAsset;
    store.saveTaskWorkloadTaskStateStoreEntry = saveTask;
    if (oldLimit === undefined) delete process.env.AIRFLOW__STATE_STORE__MAX_VALUE_STORAGE_BYTES;
    else process.env.AIRFLOW__STATE_STORE__MAX_VALUE_STORAGE_BYTES = oldLimit;
    await api.close();
    await store.close();
  }
});
