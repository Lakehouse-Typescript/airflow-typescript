import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import { AirflowApiServer, createSqliteMetadataStore, DAG, LocalExecutor, task } from '../dist/index.js';
import { encodeExecutionPayload } from '../dist/executor/execution-api.js';

test('worker requests respect team ownership of XComs and variables', async () => {
  const previous = process.env.AIRFLOW__CORE__MULTI_TEAM;
  process.env.AIRFLOW__CORE__MULTI_TEAM = 'true';
  const store = createSqliteMetadataStore(':memory:');
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'api', executionApiToken: 'worker', logger: false });
  const request = async (method, path, token, payload, status) => {
    const response = await api.app.inject({ method, url: '/api/v2/execution/workloads/' + path,
      headers: { authorization: 'Bearer ' + token }, ...(payload === undefined ? {} : { payload }) });
    assert.equal(response.statusCode, status, response.body);
    return response.body ? response.json() : null;
  };
  try {
    await store.syncTeams(['alpha', 'beta']);
    for (const team of ['alpha', 'beta']) {
      const dagId = team + '_dag';
      const bundleName = team + '_bundle';
      const bundleVersion = 'a'.repeat(64);
      const root = '/virtual/' + bundleName;
      const dag = new DAG({ dagId, isPausedUponCreation: false, tasks: [task('work', () => team)] });
      await store.saveDagDefinition(dag.toDefinition(), new Date(),
        { root, file: root + '/dag.ts', bundleName, bundleVersion },
        { bundleName, bundleVersion, archive: 'snapshot', teamName: team });
      const created = await api.app.inject({ method: 'POST', url: '/api/v2/dags/' + dagId + '/dagRuns',
        headers: { authorization: 'Bearer api' }, payload: { dag_run_id: 'run', logical_date: null } });
      assert.equal(created.statusCode, 200, created.body);
      await new LocalExecutor({ metadataStore: store }).runPersisted(dag, await store.getDagRunRecord(dagId, 'run'));
    }
    await store.createVariable('beta_key', 'original', null, new Date(), 'beta');
    const workloadId = randomUUID();
    await store.enqueueTaskWorkload({ workloadId, dagId: 'alpha_dag', runId: 'run', taskId: 'work',
      mapIndex: -1, tryNumber: 1, bundleName: 'alpha_bundle', bundleVersion: 'a'.repeat(64), payload: 'payload' });
    const claim = await request('POST', 'claim', 'worker', { worker_id: 'worker' }, 200);
    const path = workloadId + '/';
    const query = new URLSearchParams({ dag_id: 'beta_dag', run_id: 'run', task_id: 'work', key: 'return_value' });
    await request('GET', path + 'xcom/value?' + query, claim.leaseToken, undefined, 403);
    await request('POST', path + 'xcom', claim.leaseToken, {
      dag_id: 'beta_dag', run_id: 'run', task_id: 'work', key: 'shared', value_payload: encodeExecutionPayload(1),
    }, 403);
    await request('PUT', path + 'variables/beta_key', claim.leaseToken, { value: 'changed' }, 403);
    await request('DELETE', path + 'variables/beta_key', claim.leaseToken, undefined, 403);
    assert.equal((await store.getVariable('beta_key')).value, 'original');
    await request('PUT', path + 'variables/alpha_key', claim.leaseToken, { value: 'owned' }, 204);
    assert.equal((await store.getVariable('alpha_key')).value, 'owned');
    await request('DELETE', path + 'variables/alpha_key', claim.leaseToken, undefined, 204);
    assert.equal(await store.getVariable('alpha_key'), null);
  } finally {
    await api.close();
    await store.close();
    if (previous === undefined) delete process.env.AIRFLOW__CORE__MULTI_TEAM;
    else process.env.AIRFLOW__CORE__MULTI_TEAM = previous;
  }
});
