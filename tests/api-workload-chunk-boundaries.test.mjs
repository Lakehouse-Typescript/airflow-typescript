import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import { AirflowApiServer, createSqliteMetadataStore, DAG, LocalExecutor, task } from '../dist/index.js';

test('workload chunk endpoints validate credentials, indices and active leases', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'api', executionApiToken: 'worker', logger: false });
  const snapshot = store.getDagBundleSnapshot.bind(store);
  const id = randomUUID();
  const request = async (method, path, token, payload, status) => {
    const response = await api.app.inject({ method, url: '/api/v2/execution/workloads/' + path,
      headers: { authorization: 'Bearer ' + token }, ...(payload === undefined ? {} : { payload }) });
    assert.equal(response.statusCode, status, method + ' ' + path + ' ' + response.body);
    return response;
  };
  try {
    const dag = new DAG({ dagId: 'chunk_bounds', tasks: [task('work', () => 1)] });
    await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    await store.enqueueTaskWorkload({ workloadId: id, dagId: dag.dagId, runId: 'run', taskId: 'work',
      mapIndex: -1, tryNumber: 1, bundleName: 'bundle', bundleVersion: 'a'.repeat(64), payload: 'payload' });
    const claim = () => request('POST', 'claim', 'worker', { worker_id: 'worker' }, 200);
    await request('POST', 'claim', 'worker', { worker_id: 'worker' }, 503);
    const workload = await store.getTaskWorkload(id);
    const now = new Date();
    await store.releaseTaskWorkloadLease(id, workload.workerId, now);
    store.getDagBundleSnapshot = async () => ({ bundleName: 'bundle' });
    const token = (await claim()).json().leaseToken;
    for (const index of ['invalid', '-1', '01', '9007199254740992']) {
      await request('GET', id + '/payload/chunks/' + index, token, undefined, 400);
      await request('GET', id + '/result/chunks/' + index, 'api', undefined, 400);
    }
    await request('GET', id + '/payload/chunks/0', 'invalid', undefined, 401);
    await request('GET', id + '/payload/chunks/0', token, undefined, 404);
    await request('GET', id + '/result/chunks/0', 'api', undefined, 404);
    await request('POST', id + '/release', token, undefined, 204);
    await request('GET', id + '/payload/chunks/0', token, undefined, 409);
  } finally {
    store.getDagBundleSnapshot = snapshot;
    await api.close(); await store.close();
  }
});
