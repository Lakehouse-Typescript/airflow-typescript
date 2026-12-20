import assert from 'node:assert/strict';
import test from 'node:test';
import { createSqliteMetadataStore, DAG, LocalExecutor, task } from '../dist/index.js';
import { createManualDagRun } from '../dist/manual-dag-run-service.js';

test('a timeout records tasks that have not yet been initialized', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const dag = new DAG({ dagId: 'timeout_before_tasks', isPausedUponCreation: false,
    tasks: [task('work', () => 1, { retries: 2, queue: 'reports', poolSlots: 2 }),
      task('cleanup', () => 1).asTeardown()] });
  try {
    await store.saveDagDefinition(dag.toDefinition());
    await createManualDagRun(store, { dagId: dag.dagId, runId: 'run', logicalDate: null, triggeredBy: 'cli' });
    assert.deepEqual(await store.listTaskInstances(dag.dagId, 'run'), []);
    await store.db.updateTable('dag_runs').set({ state: 'running', start_date: new Date().toISOString() })
      .where('dag_id', '=', dag.dagId).where('run_id', '=', 'run').execute();
    const definitions = dag.toDefinition().tasks;
    assert.equal(await store.setDagRunState(dag.dagId, 'run', 'failed', definitions, new Date(), { timedOut: true }), 'updated');
    const instances = await store.listTaskInstances(dag.dagId, 'run');
    assert.deepEqual(instances.map(({ taskId, state, tryNumber }) => [taskId, state, tryNumber]),
      [['cleanup', 'skipped', 0], ['work', 'skipped', 0]]);
    const work = instances.find((item) => item.taskId === 'work');
    assert.deepEqual([work.maxTries, work.queue, work.poolSlots], [3, 'reports', 2]);
    assert.equal(await store.setDagRunState(dag.dagId, 'run', 'failed', definitions, new Date(), { timedOut: true }), 'conflict');
    await assert.rejects(store.setDagRunState(dag.dagId, 'run', 'success', definitions, new Date(), { timedOut: true }), /must transition to failed/);
  } finally { await store.close(); }
});

test('finalization waits for teardown and clears state after active work succeeds', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const key = 'AIRFLOW__STATE_STORE__CLEAR_ON_SUCCESS';
  const previous = process.env[key];
  const work = task('work', () => 1);
  const pending = task('pending', () => 1).dependsOn(work);
  const cleanup = task('cleanup', () => 1).dependsOn(pending).asTeardown();
  const dag = new DAG({ dagId: 'finalization', tasks: [work, pending, cleanup] });
  try {
    await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    await store.db.updateTable('dag_runs').set({ state: 'running', end_date: null })
      .where('dag_id', '=', dag.dagId).where('run_id', '=', 'run').execute();
    for (const [taskId, state] of [['work', 'running'], ['pending', 'queued'], ['cleanup', 'none']]) {
      await store.db.updateTable('task_instances').set({ state, end_date: null })
        .where('dag_id', '=', dag.dagId).where('run_id', '=', 'run').where('task_id', '=', taskId).execute();
    }
    await store.setTaskStateStoreEntry(dag.dagId, 'run', 'work', -1, 'cursor', 42, null);
    process.env[key] = 'true';
    assert.equal(await store.setDagRunState(dag.dagId, 'run', 'success', dag.toDefinition().tasks), 'updated');
    assert.equal((await store.getDagRun(dag.dagId, 'run')).state, 'running');
    assert.equal((await store.getTaskInstance(dag.dagId, 'run', 'work')).state, 'success');
    assert.equal((await store.getTaskInstance(dag.dagId, 'run', 'pending')).state, 'skipped');
    assert.equal((await store.getTaskInstance(dag.dagId, 'run', 'cleanup')).state, 'none');
    assert.equal(await store.getTaskStateStoreEntry(dag.dagId, 'run', 'work', -1, 'cursor'), null);
    await store.db.updateTable('task_instances').set({ state: 'success' })
      .where('dag_id', '=', dag.dagId).where('run_id', '=', 'run').where('task_id', '=', 'cleanup').execute();
    assert.equal(await store.setDagRunState(dag.dagId, 'run', 'success', dag.toDefinition().tasks), 'updated');
    assert.equal((await store.getDagRun(dag.dagId, 'run')).state, 'success');
  } finally {
    if (previous === undefined) delete process.env[key]; else process.env[key] = previous;
    await store.close();
  }
});
