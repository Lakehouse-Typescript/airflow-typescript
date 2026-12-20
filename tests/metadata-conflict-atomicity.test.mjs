import assert from 'node:assert/strict';
import { CompiledQuery } from 'kysely';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import { createSqliteMetadataStore, DAG, LocalExecutor, task } from '../dist/index.js';
import { createTaskInstanceClearTarget } from '../dist/task-clear-selection.js';

test('metadata mutations roll back when a conditional write changes no rows', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const dag = new DAG({ dagId: 'conditional_writes', tasks: [task('first', () => 1), task('second', () => 2)] });
  const sql = (statement) => store.db.executeQuery(CompiledQuery.raw(statement));
  const instance = (id) => store.getTaskInstance(dag.dagId, 'run', id);
  try {
    await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    const first = await instance('first');
    const second = await instance('second');
    await sql(`CREATE TEMP TRIGGER skip_state_write BEFORE UPDATE OF state ON task_instances
      BEGIN SELECT RAISE(IGNORE); END`);
    assert.equal((await store.patchTaskInstances([], [first], { newState: 'failed' })).state, 'conflict');
    await sql('DROP TRIGGER skip_state_write');
    await sql(`CREATE TEMP TRIGGER skip_task_delete BEFORE DELETE ON task_instances
      BEGIN SELECT RAISE(IGNORE); END`);
    assert.equal(await store.deleteTaskInstance(first), 'conflict');
    await sql('DROP TRIGGER skip_task_delete');
    await sql(`CREATE TEMP TRIGGER skip_run_delete BEFORE DELETE ON dag_runs
      BEGIN SELECT RAISE(IGNORE); END`);
    assert.equal(await store.deleteDagRun(dag.dagId, 'run'), 'conflict');
    await sql('DROP TRIGGER skip_run_delete');

    assert.equal((await store.patchTaskInstances([], [second], { newState: 'failed' })).state, 'updated');
    const target = createTaskInstanceClearTarget(await instance('second'), dag.toDefinition());
    const patch = () => store.patchTaskInstances([], [first], { newState: 'skipped', failedDownstreamTargets: [target] });
    await sql(`CREATE TEMP TRIGGER skip_clear BEFORE UPDATE OF state ON task_instances
      WHEN NEW.state = 'none' BEGIN SELECT RAISE(IGNORE); END`);
    assert.equal((await patch()).state, 'conflict');
    await sql('DROP TRIGGER skip_clear');
    await sql(`CREATE TEMP TRIGGER skip_requeue BEFORE UPDATE OF state ON dag_runs
      WHEN NEW.state = 'queued' BEGIN SELECT RAISE(IGNORE); END`);
    assert.equal((await patch()).state, 'conflict');
    assert.equal((await instance('first')).state, 'success');
    assert.equal((await instance('second')).state, 'failed');
    assert.equal((await store.getDagRun(dag.dagId, 'run')).state, 'success');
    await sql('DROP TRIGGER skip_requeue');
    assert.equal((await patch()).state, 'updated');
  } finally { await store.close(); }
});

test('clearing rolls back version changes and run resets on a conditional write conflict', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const makeDag = (description) => new DAG({ dagId: 'clear_conflicts', description, tasks: [task('work', () => 1)] });
  const dag = makeDag('first');
  const sql = (statement) => store.db.executeQuery(CompiledQuery.raw(statement));
  try {
    await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    const before = await store.getDagRun('clear_conflicts', 'run');
    const instance = await store.getTaskInstance('clear_conflicts', 'run', 'work');
    const target = createTaskInstanceClearTarget(instance, dag.toDefinition());
    await store.saveDagDefinition(makeDag('second').toDefinition());
    const clear = () => store.clearTaskInstances([target], { runOnLatestVersion: true });
    for (const [table, column] of [
      ['dag_runs', 'created_dag_version_id'], ['task_instances', 'dag_version_id'], ['dag_runs', 'state'],
      ['task_instances', 'state'],
    ]) {
      await sql(`CREATE TEMP TRIGGER skip_write BEFORE UPDATE OF ${column} ON ${table}
        BEGIN SELECT RAISE(IGNORE); END`);
      assert.equal((await clear()).state, 'conflict', `${table}.${column}`);
      await sql('DROP TRIGGER skip_write');
      assert.deepEqual(await store.getDagRun('clear_conflicts', 'run'), before);
      assert.deepEqual(await store.getTaskInstance('clear_conflicts', 'run', 'work'), instance);
    }
    assert.equal((await clear()).state, 'cleared');
    assert.equal((await store.getDagRun('clear_conflicts', 'run')).state, 'queued');
  } finally { await store.close(); }
});

test('clearing active work rolls back cancellation and notes when a write conflicts', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const dag = new DAG({ dagId: 'active_conflicts', tasks: [task('work', () => 1)] });
  const sql = (statement) => store.db.executeQuery(CompiledQuery.raw(statement));
  try {
    await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    await store.db.updateTable('dag_runs').set({ state: 'running', end_date: null }).execute();
    const instance = await store.getTaskInstance(dag.dagId, 'run', 'work');
    await store.saveTaskInstance({ ...instance, state: 'running', endDate: null });
    const workloadId = randomUUID();
    await store.enqueueTaskWorkload({ workloadId, dagId: dag.dagId, runId: 'run', taskId: 'work',
      mapIndex: -1, tryNumber: instance.tryNumber, queue: 'default', bundleName: 'bundle',
      bundleVersion: 'a'.repeat(64), payload: 'payload' });
    const target = createTaskInstanceClearTarget(await store.getTaskInstance(dag.dagId, 'run', 'work'), dag.toDefinition());
    const clear = () => store.clearTaskInstances([target], { note: 'Restart' });
    for (const state of ['queued', 'running']) {
      await sql(`CREATE TEMP TRIGGER skip_write BEFORE UPDATE OF state ON task_workloads
        BEGIN SELECT RAISE(IGNORE); END`);
      assert.equal((await clear()).state, 'conflict');
      assert.equal((await store.getTaskWorkload(workloadId)).state, state);
      await sql('DROP TRIGGER skip_write');
      if (state === 'queued') {
        const now = new Date();
        await store.claimNextTaskWorkload('worker', 'default', now, new Date(+now + 60_000));
      }
    }
    await sql(`CREATE TEMP TRIGGER skip_note BEFORE UPDATE OF note ON task_instances
      BEGIN SELECT RAISE(IGNORE); END`);
    assert.equal((await clear()).state, 'conflict');
    assert.equal((await store.getTaskWorkload(workloadId)).state, 'running');
    assert.equal((await store.getTaskInstance(dag.dagId, 'run', 'work')).note, null);
    await sql('DROP TRIGGER skip_note');
    assert.equal((await clear()).state, 'pending');
    assert.equal((await store.getTaskWorkload(workloadId)).state, 'cancelling');
  } finally { await store.close(); }
});
