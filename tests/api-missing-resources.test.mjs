import assert from 'node:assert/strict';
import test from 'node:test';
import { AirflowApiServer, createSqliteMetadataStore, DAG, LocalExecutor, task } from '../dist/index.js';

test('resource endpoints report missing DAGs, runs, tasks and XCom entries', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
  const request = async (method, path, payload) => {
    const response = await api.app.inject({ method, url: '/api/v2/' + path,
      headers: { authorization: 'Bearer test' }, ...(payload === undefined ? {} : { payload }) });
    assert.equal(response.statusCode, 404, `${method} ${path} ${response.body}`);
  };
  try {
    const dag = new DAG({ dagId: 'present', tasks: [task('work', () => 1)] });
    await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    for (const path of ['dags/absent/dagVersions', 'dags/absent/tasks', 'dags/absent/dagRuns',
      'dagSources/absent', 'dagSources/present?version_number=999']) {
      await request('GET', path);
    }
    const instances = (dagId, runId, taskId) => `dags/${dagId}/dagRuns/${runId}/taskInstances/${taskId}`;
    for (const path of [instances('absent', 'run', 'work'), instances('present', 'absent', 'work'),
      instances('present', 'run', 'absent')]) {
      await request('GET', path + '/xcomEntries');
      await request('GET', path + '/links');
    }
    const missing = instances('absent', 'run', 'work') + '/xcomEntries';
    await request('POST', missing, { key: 'value', value: 1 });
    await request('GET', missing + '/value');
    await request('PATCH', missing + '/value', { value: 2 });
    await request('DELETE', missing + '/value');
    const existing = instances('present', 'run', 'work') + '/xcomEntries';
    await request('POST', existing, { key: 'value', value: 1, map_index: 42 });
    await request('GET', existing + '/missing');
    await request('PATCH', existing + '/missing', { value: 2 });
    await request('DELETE', existing + '/missing');
    await request('DELETE', instances('present', 'run', 'absent'));
  } finally {
    await api.close();
    await store.close();
  }
});
