import assert from 'node:assert/strict';
import test from 'node:test';
import { AirflowApiServer, createSqliteMetadataStore, DAG, LocalExecutor, task } from '../dist/index.js';

test('task resources report missing instances and changes during a write', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
  const root = '/api/v2/dags/resources/dagRuns/run/taskInstances/';
  const request = async (method, path, status, payload) => {
    const response = await api.app.inject({ method, url: root + path,
      headers: { authorization: 'Bearer test' }, ...(payload === undefined ? {} : { payload }) });
    assert.equal(response.statusCode, status, method + ' ' + path + ': ' + response.body);
    return response.body ? response.json() : null;
  };
  const write = store.setTaskStateStoreEntry;
  try {
    await new LocalExecutor({ metadataStore: store }).run(
      new DAG({ dagId: 'resources', tasks: [task('work', () => 1)] }), { runId: 'run' });
    for (const [method, suffix, payload] of [
      ['GET', '/checkpoint'], ['PUT', '/checkpoint', { value: 1 }],
      ['PATCH', '/checkpoint', { value: 1 }], ['DELETE', '/checkpoint'], ['DELETE', ''],
    ]) {
      const result = await request(method, 'missing/state-store' + suffix, 404, payload);
      assert.match(result.detail, /DAG, DAG run, task, or task instance/);
    }
    await request('GET', 'missing/dependencies', 404);
    store.setTaskStateStoreEntry = async () => false;
    assert.match((await request('PUT', 'work/state-store/checkpoint', 404, { value: 1 })).detail,
      /task instance was not found/i);
  } finally {
    store.setTaskStateStoreEntry = write;
    await api.close();
    await store.close();
  }
});

test('human input endpoints handle missing attempts and storage failures', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
  const path = '/api/v2/dags/review/dagRuns/run/taskInstances/approve/-1/hitlDetails';
  const request = async (method, suffix, status, payload) => {
    const response = await api.app.inject({ method, url: path + suffix,
      headers: { authorization: 'Bearer test' }, ...(payload === undefined ? {} : { payload }) });
    assert.equal(response.statusCode, status, method + ' ' + suffix + ': ' + response.body);
    return response.json();
  };
  const attempt = store.getTaskInstanceAttempt;
  const submit = store.submitHITLResponse;
  try {
    const dag = new DAG({ dagId: 'review', tasks: [task('approve', ({ requestInput }) =>
      requestInput({ subject: 'Review', options: ['yes', 'no'] }))] });
    await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    store.getTaskInstanceAttempt = async () => null;
    assert.match((await request('GET', '', 404)).detail, /task instance was not found/i);
    await request('GET', '/tries/1', 404);
    store.getTaskInstanceAttempt = attempt;
    store.submitHITLResponse = async () => { throw new Error('Response storage unavailable'); };
    await request('PATCH', '', 500, { chosen_options: ['yes'] });
    assert.equal((await store.getHITLDetail('review', 'run', 'approve')).respondedAt, null);
  } finally {
    store.getTaskInstanceAttempt = attempt;
    store.submitHITLResponse = submit;
    await api.close();
    await store.close();
  }
});
