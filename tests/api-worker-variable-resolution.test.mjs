import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import { AirflowApiServer, createSqliteMetadataStore, DAG, LocalExecutor, task } from '../dist/index.js';

test('worker variable reads prefer environment values and fall back to metadata', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'api', executionApiToken: 'worker', logger: false });
  const workloadId = randomUUID();
  const envKey = 'AIRFLOW_VAR_WORKER_REGION';
  const previous = process.env[envKey];
  try {
    const dag = new DAG({ dagId: 'variables', tasks: [task('work', () => 1)] });
    await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    await store.createVariable('worker_region', 'stored');
    await store.enqueueTaskWorkload({ workloadId, dagId: dag.dagId, runId: 'run', taskId: 'work',
      mapIndex: -1, tryNumber: 1, bundleName: 'bundle', bundleVersion: 'a'.repeat(64), payload: 'payload' });
    store.getDagBundleSnapshot = async () => ({ bundleName: 'bundle' });
    const claim = await api.app.inject({ method: 'POST', url: '/api/v2/execution/workloads/claim',
      headers: { authorization: 'Bearer worker' }, payload: { worker_id: 'worker' } });
    assert.equal(claim.statusCode, 200, claim.body);
    const token = claim.json().leaseToken;
    const read = async (key) => {
      const response = await api.app.inject({ method: 'GET',
        url: `/api/v2/execution/workloads/${workloadId}/variables/${key}`,
        headers: { authorization: 'Bearer ' + token } });
      assert.equal(response.statusCode, 200, response.body);
      return response.json().value;
    };
    process.env[envKey] = 'environment';
    assert.equal(await read('worker_region'), 'environment');
    delete process.env[envKey];
    assert.equal(await read('worker_region'), 'stored');
    assert.equal(await read('absent_region'), null);
  } finally {
    if (previous === undefined) delete process.env[envKey];
    else process.env[envKey] = previous;
    await api.close();
    await store.close();
  }
});
