import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import { AirflowApiServer, createSqliteMetadataStore, DAG, LocalExecutor, task } from '../dist/index.js';
import { encodeExecutionPayload } from '../dist/executor/execution-api.js';

const endpoints = [
  ['POST', '/heartbeat'],
  ['POST', '/external-task-states', { dagId: 'dag', logicalDates: ['2026-01-01T00:00:00Z'] }],
  ['POST', '/trigger-dag-run', { dagId: 'target' }],
  ['POST', '/dag-run-state', { dagId: 'dag', runId: 'run' }],
  ['GET', '/xcom?task_id=work&key=result'],
  ['GET', '/xcom/value?dag_id=dag&run_id=run&task_id=work&key=result'],
  ['POST', '/xcom', { key: 'result', value_payload: encodeExecutionPayload(1) }],
  ['GET', '/task-state-store?key=cursor'],
  ['PUT', '/task-state-store', { key: 'cursor', value: 1 }],
  ['DELETE', '/task-state-store?key=cursor'],
  ['GET', '/asset-state-store?asset_name=orders&key=cursor'],
  ['PUT', '/asset-state-store', { asset_name: 'orders', key: 'cursor', value: 1 }],
  ['DELETE', '/asset-state-store?asset_name=orders&key=cursor'],
  ['GET', '/variables/region'],
  ['PUT', '/variables/region', { value: 'eu' }],
  ['DELETE', '/variables/region'],
  ['GET', '/connections/warehouse'],
  ['POST', '/logs', { stream: 'stdout', content: 'ready' }],
  ['POST', '/rendered-fields', { fields: { query: 'select 1' } }],
  ['POST', '/task-instance-metadata', { hostname: 'worker', unixname: null, pid: 42 }],
  ['POST', '/payload-chunks', { upload_id: '00000000-0000-4000-8000-000000000001', chunk_index: 0,
    chunk_count: 1, payload_sha256: 'a'.repeat(64), payload_chunk: 'AAAA' }],
  ['POST', '/result', { state: 'succeeded', result_payload: 'result' }],
  ['POST', '/release'],
];

async function request(api, workloadId, endpoint, token, expected) {
  const [method, suffix, payload] = endpoint;
  const response = await api.app.inject({ method, url: `/api/v2/execution/workloads/${workloadId}${suffix}`,
    ...(token === undefined ? {} : { headers: { authorization: 'Bearer ' + token } }),
    ...(payload === undefined ? {} : { payload }) });
  assert.equal(response.statusCode, expected, `${method} ${suffix}: ${response.body}`);
  return response;
}

test('execution routes require configured signing and an active workload lease', async () => {
  const envKeys = ['AIRFLOW_TS_API_TOKEN', 'AIRFLOW_TS_EXECUTION_API_TOKEN', 'AIRFLOW_TS_EXECUTION_API_SIGNING_KEY'];
  const previous = envKeys.map((key) => process.env[key]);
  for (const key of envKeys) delete process.env[key];
  const store = createSqliteMetadataStore(':memory:');
  const unconfigured = new AirflowApiServer({ metadataStore: store, logger: false });
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'api', executionApiToken: 'worker', logger: false });
  const workloadId = randomUUID();
  try {
    for (const endpoint of endpoints) await request(unconfigured, workloadId, endpoint, undefined, 503);
    const dag = new DAG({ dagId: 'lease_contract', tasks: [task('work', () => 1)] });
    await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    await store.enqueueTaskWorkload({ workloadId, dagId: dag.dagId, runId: 'run', taskId: 'work',
      mapIndex: -1, tryNumber: 1, bundleName: 'bundle', bundleVersion: 'a'.repeat(64), payload: 'payload' });
    store.getDagBundleSnapshot = async () => ({ bundleName: 'bundle' });
    const claim = await api.app.inject({ method: 'POST', url: '/api/v2/execution/workloads/claim',
      headers: { authorization: 'Bearer worker' }, payload: { worker_id: 'worker' } });
    assert.equal(claim.statusCode, 200, claim.body);
    const token = claim.json().leaseToken;
    for (const endpoint of endpoints) await request(api, workloadId, endpoint, undefined, 401);
    await request(api, workloadId, ['POST', '/release'], token, 204);
    for (const endpoint of endpoints) await request(api, workloadId, endpoint, token, 409);
  } finally {
    await unconfigured.close();
    await api.close();
    await store.close();
    envKeys.forEach((key, index) => {
      if (previous[index] === undefined) delete process.env[key]; else process.env[key] = previous[index];
    });
  }
});
