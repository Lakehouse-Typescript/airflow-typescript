import assert from 'node:assert/strict';
import test from 'node:test';
import { createSqliteMetadataStore, DAG, LocalExecutor, task } from '../dist/index.js';

test('task clears reject stale or inconsistent selections without changing other tasks', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const dag = new DAG({ dagId: 'clear_atomic', tasks: [task('first', () => 1), task('second', () => 2)] });
  const target = (taskId) => ({ dagId: dag.dagId, runId: 'run', taskId, mapIndex: -1, maxTries: 1 });
  const state = async (taskId) => (await store.getTaskInstance(dag.dagId, 'run', taskId)).state;
  try {
    await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    assert.deepEqual(await store.clearTaskInstances([]), { state: 'cleared', taskInstances: [] });
    await assert.rejects(store.clearTaskInstances([target('first')], { clearedAt: new Date(NaN) }), /valid Date/);
    await assert.rejects(store.clearTaskInstances([target('first')], { note: 'x'.repeat(1001) }), /1000/);
    await assert.rejects(store.clearTaskInstances([target('first'), { ...target('second'), runOnLatestVersion: true }]),
      /version selection must be consistent/);
    assert.equal((await store.clearTaskInstances([target('first'), { ...target('second'), expectedState: 'failed' }])).state,
      'conflict');
    assert.equal((await store.clearTaskInstances([target('first'), target('missing')])).state, 'conflict');
    assert.equal((await store.clearTaskInstances([{ ...target('first'), runId: 'missing' }])).state, 'not_found');
    assert.equal((await store.clearTaskInstances([{ ...target('first'), dagId: 'missing' }])).state, 'not_found');
    assert.equal(await state('first'), 'success');
    assert.equal(await state('second'), 'success');
    assert.equal((await store.getDagRun(dag.dagId, 'run')).state, 'success');

    await store.db.updateTable('dag_runs').set({ state: 'running', end_date: null })
      .where('dag_id', '=', dag.dagId).where('run_id', '=', 'run').execute();
    assert.equal((await store.clearTaskInstances([target('first')])).state, 'conflict');
    await store.db.updateTable('task_instances').set({ state: 'running', end_date: null })
      .where('dag_id', '=', dag.dagId).where('run_id', '=', 'run').where('task_id', '=', 'first').execute();
    assert.equal((await store.clearTaskInstances([target('first')])).state, 'conflict');
    assert.equal(await state('first'), 'running');
    assert.equal(await state('second'), 'success');
  } finally { await store.close(); }
});
