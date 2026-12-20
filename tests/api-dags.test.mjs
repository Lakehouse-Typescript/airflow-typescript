import assert from 'node:assert/strict';
import test from 'node:test';
import { AirflowApiServer, createSqliteMetadataStore, DAG, LocalExecutor, task } from '../dist/index.js';

test('DAG, run, task and XCom endpoints expose and update stored metadata', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const first = task('first', () => ({ count: 2 }));
  const second = task('second', () => 'done').dependsOn(first);
  const dag = new DAG({ dagId: 'reports', tasks: [first, second], tags: ['finance'] });
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
  const request = async (method, path, payload, status = 200) => {
    const response = await api.app.inject({
      method, url: '/api/v2/' + path, headers: { authorization: 'Bearer test' },
      ...(payload === undefined ? {} : { payload }),
    });
    assert.equal(response.statusCode, status, method + ' ' + path + ': ' + response.body.slice(0, 1000));
    if (!response.body) return null;
    return response.headers['content-type']?.includes('ndjson')
      ? response.body.trim().split('\n').map(JSON.parse) : response.json();
  };
  try {
    await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    assert.equal((await request('GET', 'dags?tags=finance')).total_entries, 1);
    assert.equal((await request('GET', 'dags/reports')).dag_id, 'reports');
    assert.equal((await request('GET', 'dags/reports/details')).dag_id, 'reports');
    await request('GET', 'dags/missing', undefined, 404);
    await request('POST', 'dags/reports/favorite', undefined, 204);
    await request('POST', 'dags/reports/favorite', undefined, 409);
    assert.equal((await request('GET', 'dags?is_favorite=true')).total_entries, 1);
    await request('POST', 'dags/reports/unfavorite', undefined, 204);
    await request('POST', 'dags/reports/unfavorite', undefined, 409);
    assert.equal((await request('PATCH', 'dags/reports', { is_paused: true })).is_paused, true);
    assert.equal((await request('PATCH', 'dags?dag_id_prefix_pattern=reports', { is_paused: false })).total_entries, 1);
    const bulk = await request('PATCH', 'dags/bulk', { actions: [
      { action: 'update', entities: [{ dag_id: 'reports', is_paused: true }], update_mask: ['is_paused'] },
      { action: 'update', entities: [{ dag_id: 'missing', is_paused: false }], action_on_non_existence: 'skip' },
    ] });
    assert.deepEqual(bulk.update.success, ['reports']);
    assert.equal((await request('GET', 'dagStats')).total_entries, 1);
    assert.deepEqual((await request('GET', 'dagStats?dag_ids=reports')).dags.map((item) => item.dag_id), ['reports']);
    assert.equal((await request('GET', 'dagStats?dag_ids=missing')).total_entries, 0);
    assert.equal((await request('GET', 'dagTags')).total_entries, 1);
    assert.equal((await request('GET', 'dags/reports/dagVersions')).total_entries, 1);
    assert.equal((await request('GET', 'dags/reports/dagVersions/1')).dag_id, 'reports');
    await request('GET', 'dags/reports/dagVersions/not-a-number', undefined, 422);
    assert.equal((await request('GET', 'dags/reports/tasks')).total_entries, 2);
    assert.equal((await request('GET', 'dags/reports/tasks/first')).task_id, 'first');
    await request('GET', 'dags/reports/tasks/missing', undefined, 404);
    assert.equal((await request('GET', 'dags/reports/dagRuns')).total_entries, 1);
    assert.equal((await request('GET', 'dags/reports/dagRuns/run')).state, 'success');
    assert.equal((await request('GET', 'dags/reports/dagRuns/run/wait?interval=1'))[0].state, 'success');
    const tasksPath = 'dags/reports/dagRuns/run/taskInstances';
    assert.equal((await request('GET', tasksPath)).total_entries, 2);
    assert.equal((await request('GET', tasksPath + '/first')).task_id, 'first');
    await request('GET', tasksPath + '/first/dependencies');
    await request('GET', tasksPath + '/first/tries');
    await request('GET', tasksPath + '/first/links');
    const xcom = tasksPath + '/first/xcomEntries';
    assert.equal((await request('POST', xcom, { key: 'custom', value: { count: 1 } }, 201)).key, 'custom');
    await request('POST', xcom, { key: 'custom', value: 2 }, 409);
    await request('POST', xcom, { key: '_airflow_loop_reserved', value: 1 }, 400);
    assert.equal((await request('GET', xcom + '/custom')).key, 'custom');
    assert.ok((await request('GET', xcom)).total_entries >= 1);
    await request('PATCH', xcom + '/custom', { value: 3 });
    await request('DELETE', xcom + '/custom', undefined, 204);
    await request('GET', xcom + '/custom', undefined, 404);
    const preview = await request('POST', 'dags/reports/dagRuns/run/clear', { dry_run: true });
    assert.equal(preview.total_entries, 2);
    await request('POST', 'dags/reports/dagRuns/run/clear', { only_new: true, only_failed: true }, 422);
    const selection = await request('POST', 'dags/reports/clearTaskInstances', {
      dag_run_id: 'run', task_ids: ['first'], include_downstream: true, only_failed: false, dry_run: true,
    });
    assert.equal(selection.total_entries, 2);
    await request('DELETE', 'dags/reports/dagRuns/run', undefined, 204);
    await request('DELETE', 'dags/reports', undefined, 204);
    await request('DELETE', 'dags/reports', undefined, 404);
  } finally { await api.close(); await store.close(); }
});
