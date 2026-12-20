import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import { CompiledQuery } from 'kysely';
import { createSqliteMetadataStore, DAG, LocalExecutor, task } from '../dist/index.js';

for (const workloadState of ['queued', 'running', 'expired']) {
  test(`finalizing ${workloadState} work rolls back on a conflicting write`, async () => {
    const store = createSqliteMetadataStore(':memory:');
    const dag = new DAG({ dagId: 'finalization_conflict', tasks: [task('work', () => 1)] });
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
      if (workloadState !== 'queued') {
        const now = new Date();
        await store.claimNextTaskWorkload('worker', 'default', now, new Date(+now + 60_000));
      }
      if (workloadState === 'expired') {
        await store.db.updateTable('task_workloads').set({ lease_expires_at: '2000-01-01T00:00:00.000Z' })
          .where('workload_id', '=', workloadId).execute();
      }
      const before = await Promise.all([
        store.getDagRun(dag.dagId, 'run'),
        store.getTaskInstance(dag.dagId, 'run', 'work'),
        store.getTaskWorkload(workloadId),
      ]);
      const finalize = () => store.setDagRunState(dag.dagId, 'run', 'failed', dag.toDefinition().tasks,
        new Date(), { timedOut: workloadState === 'expired' });
      for (const table of ['task_workloads', 'task_instances', 'dag_runs']) {
        await sql(`CREATE TEMP TRIGGER skip_write BEFORE UPDATE OF state ON ${table}
          BEGIN SELECT RAISE(IGNORE); END`);
        assert.equal(await finalize(), 'conflict', table);
        await sql('DROP TRIGGER skip_write');
        assert.deepEqual(await Promise.all([
          store.getDagRun(dag.dagId, 'run'),
          store.getTaskInstance(dag.dagId, 'run', 'work'),
          store.getTaskWorkload(workloadId),
        ]), before, table);
      }
      assert.equal(await finalize(), 'updated');
      assert.equal((await store.getDagRun(dag.dagId, 'run')).state, 'failed');
      assert.equal((await store.getTaskWorkload(workloadId)).state,
        workloadState === 'running' ? 'cancelling' : 'cancelled');
    } finally { await store.close(); }
  });
}

test('connection completion observes a competing result after a conditional write', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const sql = (statement) => store.db.executeQuery(CompiledQuery.raw(statement));
  const result = { status: true, message: 'Connected' };
  try {
    for (const [index, outcome] of ['same', 'different', 'removed'].entries()) {
      const key = String(index).repeat(64);
      await store.enqueueConnectionTestRequest({ connectionId: outcome, connType: 'example' }, key, false);
      const now = new Date();
      const claimed = await store.claimNextConnectionTestRequest('worker', 'default', now, new Date(+now + 60_000));
      const change = outcome === 'removed' ? 'DELETE FROM connection_test_requests WHERE request_id = OLD.request_id'
        : `UPDATE connection_test_requests SET state = 'success', result_message = '${outcome === 'same' ? 'Connected' : 'Changed'}'
          WHERE request_id = OLD.request_id`;
      await sql(`CREATE TEMP TRIGGER competing_result BEFORE UPDATE OF state ON connection_test_requests
        BEGIN ${change}; SELECT RAISE(IGNORE); END`);
      assert.equal(await store.finishConnectionTestRequest(claimed.requestId, 'worker', result, now), outcome === 'same');
      await sql('DROP TRIGGER competing_result');
    }
  } finally { await store.close(); }
});

test('adopting a newer DAG version waits for active work and preserves the old run on conflict', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const sql = (statement) => store.db.executeQuery(CompiledQuery.raw(statement));
  const original = new DAG({ dagId: 'latest_conflict', tasks: [task('work', () => 1)] });
  const updated = new DAG({ dagId: 'latest_conflict', tasks: [task('work', () => 1), task('new', () => 2)] });
  const clear = () => store.clearDagRunToLatestVersion(original.dagId, 'run', updated.toDefinition().tasks);
  try {
    await new LocalExecutor({ metadataStore: store }).run(original, { runId: 'run' });
    await store.saveDagDefinition(updated.toDefinition());
    const before = await store.getDagRun(original.dagId, 'run');
    await store.db.updateTable('dag_runs').set({ state: 'running' }).execute();
    assert.equal(await clear(), 'conflict');
    await store.db.updateTable('dag_runs').set({ state: before.state }).execute();

    const workloadId = randomUUID();
    await store.enqueueTaskWorkload({ workloadId, dagId: original.dagId, runId: 'run', taskId: 'work',
      mapIndex: -1, tryNumber: 1, queue: 'default', bundleName: 'bundle', bundleVersion: 'a'.repeat(64), payload: 'work' });
    assert.equal(await clear(), 'conflict');
    assert.equal(await store.cancelTaskWorkload(workloadId), 'cancelled');
    await sql('CREATE TEMP TRIGGER skip_version BEFORE UPDATE OF created_dag_version_id ON dag_runs BEGIN SELECT RAISE(IGNORE); END');
    assert.equal(await clear(), 'conflict');
    await sql('DROP TRIGGER skip_version');
    assert.deepEqual(await store.getDagRun(original.dagId, 'run'), before);
    assert.equal(await store.getTaskInstance(original.dagId, 'run', 'new'), null);
    assert.equal(await clear(), 'cleared');
    assert.equal((await store.getTaskInstance(original.dagId, 'run', 'new')).state, 'none');
  } finally { await store.close(); }
});
