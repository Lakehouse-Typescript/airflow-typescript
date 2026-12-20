import assert from 'node:assert/strict';
import test from 'node:test';
import { AirflowApiServer, createSqliteMetadataStore, CronPartitionTimetable, DAG, LocalExecutor, task, taskGroup } from '../dist/index.js';

function createApi(store) {
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
  const request = async (method, path, payload, status = 200) => {
    const response = await api.app.inject({ method, url: '/api/v2/' + path,
      headers: { authorization: 'Bearer test' }, payload });
    assert.equal(response.statusCode, status, method + ' ' + path + ': ' + response.body);
    return response.body ? response.json() : null;
  };
  return { api, request };
}

test('task group updates select nested tasks across runs', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const { api, request } = createApi(store);
  try {
    const group = taskGroup('outer', () => {
      task('first', () => 1);
      taskGroup('inner', () => task('second', () => 2));
    });
    const after = task('after', () => 3).dependsOn(group);
    const dag = new DAG({ dagId: 'groups', schedule: '@daily', startDate: new Date('2026-01-01T00:00:00Z'),
      tasks: [group, after] });
    const executor = new LocalExecutor({ metadataStore: store });
    for (const day of [1, 2, 3]) {
      await executor.run(dag, { runId: 'run_' + day, logicalDate: new Date(`2026-01-0${day}T00:00:00Z`) });
    }
    const path = 'dags/groups/dagRuns/run_2/taskGroupInstances/outer';
    const preview = await request('PATCH', path + '/dry_run', { new_state: 'skipped',
      include_past: true, include_future: true, include_downstream: true });
    assert.equal(preview.total_entries, 9);
    const unchanged = await request('PATCH', path + '?update_mask=new_state', { note: 'Ignored' });
    assert.equal(unchanged.total_entries, 2);
    assert.equal((await store.getTaskInstance('groups', 'run_2', 'outer.first', -1)).note, null);
    const noted = await request('PATCH', path + '?update_mask=note', { note: 'Reviewed', new_state: 'skipped' });
    assert.equal(noted.total_entries, 2);
    assert.equal((await store.getTaskInstance('groups', 'run_2', 'outer.first', -1)).note, 'Reviewed');
    assert.equal((await store.getTaskInstance('groups', 'run_1', 'outer.first', -1)).note, null);
    const changed = await request('PATCH', path, { new_state: 'skipped',
      include_past: true, include_future: true, include_downstream: true });
    assert.equal(changed.total_entries, 9);
    for (const day of [1, 2, 3]) {
      assert.ok((await store.listTaskInstances('groups', 'run_' + day)).every((item) => item.state === 'skipped'));
    }
    await request('PATCH', 'dags/groups/dagRuns/run_2/taskGroupInstances/missing', { note: 'x' }, 404);
    await request('PATCH', 'dags/groups/dagRuns/missing/taskGroupInstances/outer', { note: 'x' }, 404);
  } finally { await api.close(); await store.close(); }
});

test('DAG run and partition clears select versions and preserve other runs', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const { api, request } = createApi(store);
  try {
    const makeDag = (extra = false) => new DAG({ dagId: 'partitions', schedule: new CronPartitionTimetable('@daily'),
      startDate: new Date('2026-01-01T00:00:00Z'), tasks: [task('work', () => 1), ...(extra ? [task('new', () => 2)] : [])] });
    const dag = makeDag();
    const executor = new LocalExecutor({ metadataStore: store });
    for (const day of [1, 2]) {
      const date = new Date(`2026-01-0${day}T00:00:00Z`);
      await executor.run(dag, { runId: 'run_' + day, logicalDate: date, partitionKey: `2026-01-0${day}`, partitionDate: date });
    }
    await store.saveDagDefinition(makeDag(true).toDefinition());
    const onlyNew = await request('POST', 'dags/partitions/dagRuns/run_1/clear', { only_new: true, dry_run: true });
    assert.deepEqual(onlyNew.task_instances.map((item) => item.task_id), ['new']);
    await request('POST', 'dags/partitions/dagRuns/run_1/clear', { only_new: true, dry_run: false, note: 'New task' });
    assert.ok(await store.getTaskInstance('partitions', 'run_1', 'new', -1));
    const range = { partition_date_start: '2026-01-02T00:00:00Z', partition_date_end: '2026-01-02T00:00:00Z' };
    const preview = await request('POST', 'dags/partitions/clearPartitions', { ...range, clear_task_instances: true });
    assert.equal(preview.dag_runs_cleared, 1);
    assert.equal(preview.task_instances_cleared, 1);
    const bulkPreview = await request('POST', 'dags/partitions/clearDagRuns', { partition_key: '2026-01-02' });
    assert.equal(bulkPreview.total_entries, 1);
    const cleared = await request('POST', 'dags/partitions/clearPartitions', { ...range, clear_task_instances: true, dry_run: false });
    assert.equal(cleared.dag_runs_cleared, 1);
    assert.equal(cleared.task_instances_cleared, 1);
    assert.equal((await store.getDagRun('partitions', 'run_2')).partitionKey, null);
    assert.equal((await store.getDagRun('partitions', 'run_1')).partitionKey, '2026-01-01');
    await request('POST', 'dags/~/clearDagRuns', { partition_key: '2026-01-01' }, 400);
    await request('POST', 'dags/~/clearDagRuns', { dag_runs: [{ dag_run_id: 'run_1' }] }, 400);
    await request('POST', 'dags/partitions/clearDagRuns', { dag_runs: [{ dag_id: 'other', dag_run_id: 'run_1' }] }, 400);
    const applied = await request('POST', 'dags/~/clearDagRuns', { dag_runs: [
      { dag_id: 'partitions', dag_run_id: 'run_1' },
    ], dry_run: false, note: 'Rerun' });
    assert.equal(applied.total_entries, 1);
  } finally { await api.close(); await store.close(); }
});
