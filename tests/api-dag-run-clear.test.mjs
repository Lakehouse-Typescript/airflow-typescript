import assert from 'node:assert/strict';
import test from 'node:test';
import { clearDagRun, selectDagRunsForClear } from '../dist/dag-run-clear-service.js';
import { AirflowApiServer, createSqliteMetadataStore, DAG, LocalExecutor, task } from '../dist/index.js';

test('clearing only new tasks adopts the latest definition through the run service', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const initial = new DAG({ dagId: 'clear_new_service', tasks: [task('work', () => 1)] });
  const updated = new DAG({ dagId: initial.dagId, tasks: [task('work', () => 1), task('added', () => 2)] });
  try {
    await new LocalExecutor({ metadataStore: store }).run(initial, { runId: 'run' });
    await store.saveDagDefinition(updated.toDefinition());
    const dag = await store.getDagDefinitionRecord(initial.dagId);
    const record = await store.getDagRunRecord(initial.dagId, 'run');
    const result = await clearDagRun(store, dag, record, { onlyNew: true, runOnLatestVersion: true });
    assert.equal(result.state, 'cleared');
    assert.equal(result.record.dagRun.state, 'queued');
    assert.equal((await store.getTaskInstance(initial.dagId, 'run', 'added')).state, 'none');
  } finally { await store.close(); }
});

test('clearing a DAG run previews new and failed tasks and adopts the latest version', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
  const initial = new DAG({ dagId: 'clear_run', tasks: [task('work', () => 1)] });
  const updated = new DAG({ dagId: 'clear_run', tasks: [task('work', () => 2), task('added', () => 3)] });
  const clear = async (body, status = 200, run = 'run') => {
    const response = await api.app.inject({ method: 'POST', url: `/api/v2/dags/clear_run/dagRuns/${run}/clear`,
      headers: { authorization: 'Bearer test' }, payload: body });
    assert.equal(response.statusCode, status, response.body);
    return response.json();
  };
  try {
    await new LocalExecutor({ metadataStore: store }).run(initial, { runId: 'run' });
    await store.saveDagDefinition(updated.toDefinition());
    const dagRecord = await store.getDagDefinitionRecord('clear_run');
    const runRecord = await store.getDagRunRecord('clear_run', 'run');
    for (const filter of [{ onlyFailed: true }, { onlyRunning: true }]) {
      await assert.rejects(clearDagRun(store, dagRecord, runRecord,
        { ...filter, onlyNew: true, runOnLatestVersion: true }), /onlyNew/);
    }
    await assert.rejects(selectDagRunsForClear(store, 'clear_run', {}), /partition date bound/);
    await assert.rejects(selectDagRunsForClear(store, 'clear_run', {
      partitionDateStart: new Date(2), partitionDateEnd: new Date(1),
    }), /on or before/);
    const preview = await clear({ only_new: true });
    assert.deepEqual(preview.task_instances.map((item) => item.task_id), ['added']);
    assert.equal(await store.getTaskInstance('clear_run', 'run', 'added', -1), null);
    const bulk = await api.app.inject({ method: 'POST', url: '/api/v2/dags/clear_run/clearDagRuns',
      headers: { authorization: 'Bearer test' }, payload: { dag_runs: [{ dag_run_id: 'run' }], only_new: true } });
    assert.equal(bulk.statusCode, 200, bulk.body);
    assert.deepEqual(bulk.json().task_instances, preview.task_instances);
    await clear({ only_new: true, only_failed: true }, 422);
    await clear({}, 404, 'missing');
    const adopted = await clear({ only_new: true, dry_run: false, note: 'New task' });
    assert.equal(adopted.state, 'queued');
    assert.equal(adopted.note, 'New task');
    assert.equal((await store.getTaskInstance('clear_run', 'run', 'added', -1)).state, 'none');
    const work = await store.getTaskInstance('clear_run', 'run', 'work', -1);
    await store.patchTaskInstances([], [work], { newState: 'failed' });
    const failed = await clear({ only_failed: true, run_on_latest_version: true });
    assert.deepEqual(failed.task_instances.map((item) => item.task_id), ['work']);
    const cleared = await clear({ only_failed: true, dry_run: false, run_on_latest_version: true, note: 'Retry' });
    assert.equal(cleared.note, 'Retry');
    assert.equal((await store.getTaskInstance('clear_run', 'run', 'work', -1)).state, 'none');
  } finally { await api.close(); await store.close(); }
});

for (const stage of ['note', 'readback']) {
  test(`clearing reports a run deleted before ${stage}`, async () => {
    const store = createSqliteMetadataStore(':memory:');
    const dag = new DAG({ dagId: 'clear_deleted', tasks: [task('work', () => 1)] });
    const updateNote = store.updateDagRunNote.bind(store);
    const getRun = store.getDagRunRecord.bind(store);
    try {
      await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
      const definition = await store.getDagDefinitionRecord(dag.dagId);
      const record = await getRun(dag.dagId, 'run');
      const deleteRun = async () => assert.equal(await store.deleteDagRun(dag.dagId, 'run'), 'deleted');
      if (stage === 'note') {
        store.updateDagRunNote = async (...args) => { await deleteRun(); return await updateNote(...args); };
      } else {
        store.getDagRunRecord = async (...args) => { await deleteRun(); return await getRun(...args); };
      }
      const result = await clearDagRun(store, definition, record, {
        runOnLatestVersion: false, ...(stage === 'note' ? { note: 'Retry' } : {}),
      });
      assert.equal(result.state, 'not_found');
      assert.equal(result.taskInstanceCount, 1);
      assert.equal(await getRun(dag.dagId, 'run'), null);
    } finally { await store.close(); }
  });
}
