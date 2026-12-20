import assert from 'node:assert/strict';
import test from 'node:test';
import { AirflowApiServer, createSqliteMetadataStore, CronPartitionTimetable, DAG, LocalExecutor, registerTimetable, task } from '../dist/index.js';

test('task state previews respect timetable boundaries and manual run dates', { timeout: 60_000 }, async () => {
  const store = createSqliteMetadataStore(':memory:');
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
  const dates = ['2026-01-01T00:00:00Z', '2026-01-02T12:00:00Z', '2026-01-03T00:00:00Z', '2026-01-04T00:00:00Z'];
  const cases = [
    ['unscheduled', null, ['run_0', 'run_1', 'run_2', 'run_3']],
    ['once', '@once', ['run_2']],
    ['daily', '@daily', ['run_0', 'run_2', 'run_3']],
    ['partitioned', new CronPartitionTimetable('@daily'), ['run_2']],
  ];
  try {
    const executor = new LocalExecutor({ metadataStore: store });
    for (const [id, schedule, expected] of cases) {
      const dag = new DAG({ dagId: id, schedule, startDate: new Date(dates[0]), tasks: [task('work', () => 1)] });
      for (const [index, date] of dates.entries()) {
        const logicalDate = new Date(date);
        await executor.run(dag, { runId: 'run_' + index, logicalDate,
          ...(id === 'partitioned' ? { partitionKey: date.slice(0, 10), partitionDate: logicalDate } : {}) });
      }
      const response = await api.app.inject({ method: 'PATCH',
        url: `/api/v2/dags/${id}/dagRuns/run_2/taskInstances/work/dry_run`,
        headers: { authorization: 'Bearer test' }, payload: { new_state: 'skipped', include_past: true, include_future: true } });
      assert.equal(response.statusCode, 200, id + ': ' + response.body);
      assert.deepEqual(response.json().task_instances.map((item) => item.dag_run_id).sort(), expected, id);
      assert.equal((await store.getTaskInstance(id, 'run_2', 'work', -1)).state, 'success');
    }
  } finally { await api.close(); await store.close(); }
});

test('a run without a logical date limits task state previews to that run', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
  const dag = new DAG({ dagId: 'undated', schedule: '@daily', startDate: new Date('2026-01-01T00:00:00Z'),
    tasks: [task('work', () => 1)] });
  try {
    const executor = new LocalExecutor({ metadataStore: store });
    await executor.run(dag, { runId: 'first', logicalDate: null });
    await executor.run(dag, { runId: 'second', logicalDate: null });
    await executor.run(dag, { runId: 'dated', logicalDate: new Date('2026-01-02T00:00:00Z') });
    const response = await api.app.inject({ method: 'PATCH',
      url: '/api/v2/dags/undated/dagRuns/first/taskInstances/work/dry_run',
      headers: { authorization: 'Bearer test' }, payload: { new_state: 'skipped', include_past: true, include_future: true } });
    assert.equal(response.statusCode, 200, response.body);
    assert.deepEqual(response.json().task_instances.map((item) => item.dag_run_id), ['first']);
  } finally { await api.close(); await store.close(); }
});

test('task state previews report a custom timetable that stops advancing', async () => {
  const timetable = {
    timetableType: 'example.stalled.v1', description: 'Stalled', periodic: true,
    serialize: () => ({}),
    nextRunInfo: () => ({
      logicalDate: new Date('2026-01-01T00:00:00Z'),
      dataInterval: { start: new Date('2026-01-01T00:00:00Z'), end: new Date('2026-01-02T00:00:00Z') },
      runAfter: new Date('2026-01-02T00:00:00Z'),
    }),
  };
  registerTimetable(timetable.timetableType, () => timetable);
  const store = createSqliteMetadataStore(':memory:');
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
  const dag = new DAG({ dagId: 'stalled', schedule: timetable, startDate: new Date('2026-01-01T00:00:00Z'),
    tasks: [task('work', () => 1)] });
  try {
    const executor = new LocalExecutor({ metadataStore: store });
    for (const day of [1, 3]) {
      await executor.run(dag, { runId: 'run_' + day, logicalDate: new Date('2026-01-0' + day + 'T00:00:00Z') });
    }
    const response = await api.app.inject({ method: 'PATCH',
      url: '/api/v2/dags/stalled/dagRuns/run_3/taskInstances/work/dry_run',
      headers: { authorization: 'Bearer test' }, payload: { new_state: 'skipped', include_past: true } });
    assert.equal(response.statusCode, 500, response.body);
    assert.match(response.json().message, /timetable did not advance/);
    assert.equal((await store.getTaskInstance(dag.dagId, 'run_3', 'work')).state, 'success');
  } finally { await api.close(); await store.close(); }
});
