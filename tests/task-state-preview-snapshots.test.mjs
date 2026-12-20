import assert from 'node:assert/strict';
import test from 'node:test';
import { AirflowApiServer, createSqliteMetadataStore, DAG, LocalExecutor, registerTimetable, task }
  from '../dist/index.js';

const date = (day) => new Date(Date.UTC(2026, 0, day));

async function preview(api, dagId, runId) {
  const response = await api.app.inject({
    method: 'PATCH', url: `/api/v2/dags/${dagId}/dagRuns/${runId}/taskInstances/work/dry_run`,
    headers: { authorization: 'Bearer test' },
    payload: { new_state: 'skipped', include_past: true },
  });
  assert.equal(response.statusCode, 200, response.body);
  return response.json().task_instances.map((item) => item.dag_run_id).sort();
}

test('task state previews retain the anchor when a run listing is stale', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
  const list = store.listDagRunRecords;
  const dag = new DAG({ dagId: 'stale_listing', schedule: '@daily', startDate: date(1), tasks: [task('work', () => 1)] });
  try {
    const executor = new LocalExecutor({ metadataStore: store });
    await executor.run(dag, { runId: 'first', logicalDate: date(1) });
    await executor.run(dag, { runId: 'anchor', logicalDate: date(2) });
    store.listDagRunRecords = async function (...args) {
      const page = await list.apply(this, args);
      const items = page.items.filter((record) => record.dagRun.runId !== 'anchor');
      return { ...page, items, totalEntries: items.length };
    };
    assert.deepEqual(await preview(api, dag.dagId, 'anchor'), ['anchor', 'first']);
    assert.equal((await store.getTaskInstance(dag.dagId, 'anchor', 'work')).state, 'success');
  } finally {
    store.listDagRunRecords = list;
    await api.close();
    await store.close();
  }
});

test('task state previews stop when a custom timetable advances beyond the selected range', async () => {
  const timetable = {
    timetableType: 'example.preview-range.v1', description: 'Preview range', periodic: true,
    serialize: () => ({}),
    nextRunInfo: (previous) => {
      const day = previous === null ? 1 : 5;
      return { logicalDate: date(day), dataInterval: { start: date(day), end: date(day + 1) }, runAfter: date(day + 1) };
    },
  };
  registerTimetable(timetable.timetableType, () => timetable);
  const store = createSqliteMetadataStore(':memory:');
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
  const dag = new DAG({ dagId: 'preview_range', schedule: timetable, startDate: date(1), tasks: [task('work', () => 1)] });
  try {
    const executor = new LocalExecutor({ metadataStore: store });
    for (const day of [1, 2, 3]) await executor.run(dag, { runId: 'day_' + day, logicalDate: date(day) });
    assert.deepEqual(await preview(api, dag.dagId, 'day_3'), ['day_1', 'day_3']);
  } finally {
    await api.close();
    await store.close();
  }
});
