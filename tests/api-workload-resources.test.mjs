import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import { AirflowApiServer, asset, createSqliteMetadataStore, DAG, LocalExecutor, task } from '../dist/index.js';
import { encodeExecutionPayload, executionPayloadSha256 } from '../dist/executor/execution-api.js';

test('execution API persists XCom and task state only while a workload is active', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'api', executionApiToken: 'worker', logger: false });
  const workloadId = randomUUID();
  const base = `/api/v2/execution/workloads/${workloadId}`;
  const request = (method, path, token, payload) => api.app.inject({ method, url: path,
    headers: { authorization: 'Bearer ' + token }, ...(payload === undefined ? {} : { payload }) });
  const check = async (method, path, token, payload, status) => {
    const response = await request(method, path, token, payload);
    assert.equal(response.statusCode, status, `${method} ${path}: ${response.body}`);
    return response;
  };
  try {
    const dag = new DAG({ dagId: 'workload_resources', tasks: [task('work', () => 1)] });
    await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    await store.enqueueTaskWorkload({ workloadId, dagId: dag.dagId, runId: 'run', taskId: 'work',
      mapIndex: -1, tryNumber: 1, bundleName: 'bundle', bundleVersion: 'a'.repeat(64), payload: 'payload' });
    store.getDagBundleSnapshot = async () => ({ bundleName: 'bundle' });
    const claim = await check('POST', '/api/v2/execution/workloads/claim', 'worker', { worker_id: 'worker' }, 200);
    const token = claim.json().leaseToken;
    const query = new URLSearchParams({ dag_id: dag.dagId, run_id: 'run', task_id: 'work', key: 'result' });
    await check('GET', `${base}/xcom/value?${query}`, 'invalid', undefined, 401);
    await check('POST', `${base}/xcom`, token, { key: 'result', value_payload: 'invalid' }, 400);
    await check('POST', `${base}/xcom`, token, { key: 'result', value_upload_id: randomUUID() }, 400);
    await check('POST', `${base}/xcom`, token,
      { key: 'result', value_payload: encodeExecutionPayload(42), dag_id: dag.dagId }, 400);
    await check('POST', `${base}/xcom`, token, { key: 'result', value_payload: encodeExecutionPayload(42),
      dag_id: dag.dagId, run_id: 'run', task_id: 'missing' }, 404);
    const uploadId = randomUUID();
    const encoded = encodeExecutionPayload({ count: 2 });
    const chunk = { upload_id: uploadId, chunk_index: 0, chunk_count: 1,
      payload_sha256: executionPayloadSha256(encoded), payload_chunk: encoded };
    await check('POST', `${base}/payload-chunks`, token, chunk, 204);
    await check('POST', `${base}/payload-chunks`, token,
      { ...chunk, payload_chunk: encodeExecutionPayload({ count: 3 }) }, 400);
    await check('POST', `${base}/xcom`, token, { key: 'result', value_upload_id: uploadId,
      dag_id: dag.dagId, run_id: 'run', task_id: 'work' }, 204);
    await check('POST', `${base}/xcom`, token, { key: 'result', value_payload: encodeExecutionPayload({ count: 2 }) }, 204);
    const result = await check('GET', `${base}/xcom/value?${query}`, token, undefined, 200);
    assert.deepEqual(result.json(), { value: { count: 2 } });
    await check('PUT', `${base}/task-state-store`, token, { key: 'cursor', value: { offset: 3 }, expires_at: null }, 204);
    const state = await check('GET', `${base}/task-state-store?key=cursor`, token, undefined, 200);
    assert.deepEqual(state.json(), { exists: true, value: { offset: 3 } });
    const exists = await check('GET', `${base}/task-state-store?key=cursor&exists_only=true`, token, undefined, 200);
    assert.deepEqual(exists.json(), { exists: true });
    await check('DELETE', `${base}/task-state-store?key=cursor`, token, undefined, 204);
    const deleted = await check('GET', `${base}/task-state-store?key=cursor`, token, undefined, 200);
    assert.deepEqual(deleted.json(), { exists: false, value: null });
    await check('POST', `${base}/release`, token, undefined, 204);
    await check('GET', `${base}/xcom/value?${query}`, token, undefined, 409);
    await check('PUT', `${base}/task-state-store`, token, { key: 'cursor', value: 4 }, 409);
  } finally { await api.close(); await store.close(); }
});

test('execution resource routes propagate storage outages without writing values', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'api', executionApiToken: 'worker', logger: false });
  const workloadId = randomUUID();
  const output = asset('test://workload_outage');
  const dag = new DAG({ dagId: 'workload_outage', tasks: [task('work', () => 1, { outlets: [output] })] });
  const originals = new Map();
  const request = (method, url, token, payload) => api.app.inject({ method, url,
    headers: { authorization: 'Bearer ' + token }, ...(payload === undefined ? {} : { payload }) });
  try {
    await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    await store.enqueueTaskWorkload({ workloadId, dagId: dag.dagId, runId: 'run', taskId: 'work',
      mapIndex: -1, tryNumber: 1, bundleName: 'bundle', bundleVersion: 'a'.repeat(64), payload: 'payload' });
    store.getDagBundleSnapshot = async () => ({ bundleName: 'bundle' });
    const claim = await request('POST', '/api/v2/execution/workloads/claim', 'worker', { worker_id: 'worker' });
    assert.equal(claim.statusCode, 200, claim.body);
    const token = claim.json().leaseToken;
    const base = '/api/v2/execution/workloads/' + workloadId;
    const query = new URLSearchParams({ dag_id: dag.dagId, run_id: 'run', task_id: 'work', key: 'result' });
    for (const [method, verb, path, payload] of [
      ['getTaskClientXCom', 'GET', '/xcom/value?' + query],
      ['saveTaskWorkloadXCom', 'POST', '/xcom', { key: 'result', value_payload: encodeExecutionPayload(2) }],
      ['setTaskWorkloadVariable', 'PUT', '/variables/key', { value: 'value' }],
      ['deleteTaskWorkloadVariable', 'DELETE', '/variables/key'],
      ['setTaskAssetStateStoreEntry', 'PUT', '/asset-state-store', { asset_uri: output.uri, key: 'cursor', value: 2 }],
    ]) {
      originals.set(method, store[method]);
      let calls = 0;
      store[method] = async () => { calls++; throw new Error('Storage unavailable'); };
      const response = await request(verb, base + path, token, payload);
      assert.equal(calls, 1, method + ': ' + response.body);
      assert.equal(response.statusCode, 500, method + ': ' + response.body);
      assert.equal(response.json().message, 'Storage unavailable');
      store[method] = originals.get(method);
    }
    assert.equal(await store.getXCom(dag.dagId, 'run', 'work', 'result', -1), undefined);
    assert.equal(await store.getXCom(dag.dagId, 'run', 'work', 'return_value', -1), 1);
  } finally {
    for (const [method, original] of originals) store[method] = original;
    await api.close();
    await store.close();
  }
});
