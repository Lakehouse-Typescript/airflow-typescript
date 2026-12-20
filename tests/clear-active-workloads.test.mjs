import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import { createPostgresMetadataStore, createSqliteMetadataStore, DAG, LocalExecutor, task } from '../dist/index.js';

async function activeRun(store, state) {
  const dagId = 'active_clear_' + randomUUID();
  const dag = new DAG({ dagId, isPausedUponCreation: false, tasks: [task('work', () => 'done')] });
  await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
  await store.db.updateTable('dag_runs').set({ state: 'running', end_date: null })
    .where('dag_id', '=', dagId).where('run_id', '=', 'run').execute();
  const instance = await store.getTaskInstance(dagId, 'run', 'work', -1);
  await store.saveTaskInstance({ ...instance, state, endDate: null });
  const workload = { workloadId: randomUUID(), dagId, runId: 'run', taskId: 'work',
    mapIndex: -1, tryNumber: instance.tryNumber, queue: 'clear_' + randomUUID(),
    bundleName: 'bundle', bundleVersion: 'a'.repeat(64), payload: 'payload' };
  await store.enqueueTaskWorkload(workload);
  return { dagId, dag, workload, target: { dagId, runId: 'run', taskId: 'work', mapIndex: -1,
    maxTries: 1, expectedTryNumber: instance.tryNumber, expectedState: state } };
}

for (const dialect of ['sqlite', 'postgres']) {
  test(`${dialect} clears queued and running workloads without racing their workers`, {
    skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL,
  }, async () => {
    const store = dialect === 'sqlite' ? createSqliteMetadataStore(':memory:')
      : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
    const dags = [];
    try {
      for (const state of ['queued', 'running']) {
        const fixture = await activeRun(store, state);
        dags.push(fixture.dagId);
        const { dagId, workload, target } = fixture;
        if (state === 'running') {
          const now = new Date();
          await store.claimNextTaskWorkload('worker', workload.queue, now, new Date(now.getTime() + 60_000));
        }
        assert.equal((await store.clearTaskInstances([{ ...target, expectedTryNumber: 999 }])).state, 'conflict');
        assert.equal((await store.clearTaskInstances([target], { resetDagRuns: false })).state, 'conflict');
        const result = await store.clearTaskInstances([target], { note: 'Restart requested' });
        assert.equal(result.state, 'pending');
        assert.equal(result.taskInstances[0].note, 'Restart requested');
        assert.equal((await store.getTaskInstance(dagId, 'run', 'work', -1)).state, state);
        assert.equal((await store.getTaskWorkload(workload.workloadId)).state,
          state === 'queued' ? 'cancelled' : 'cancelling');
        if (state === 'running') {
          assert.equal((await store.clearTaskInstances([target])).state, 'pending');
          await store.db.updateTable('task_workloads').set({ lease_expires_at: '2000-01-01T00:00:00.000Z' })
            .where('workload_id', '=', workload.workloadId).execute();
          assert.equal((await store.clearTaskInstances([target])).state, 'conflict');
          assert.equal(await store.finishTaskWorkload(workload.workloadId, 'worker', 'cancelled', ''), false);
        }
      }
    } finally {
      try { for (const dagId of dags) await store.deleteDagDefinition(dagId); } finally { await store.close(); }
    }
  });

  test(`${dialect} resets a triggered run and fences its old execution`, {
    skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL,
  }, async () => {
    const store = dialect === 'sqlite' ? createSqliteMetadataStore(':memory:')
      : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
    const dags = [];
    try {
      const parent = await activeRun(store, 'running');
      dags.push(parent.dagId);
      const target = await activeRun(store, 'running');
      dags.push(target.dagId);
      const parentLease = await store.claimDagRunExecutionLease(parent.dagId, 'run', 'running');
      const oldLease = await store.claimDagRunExecutionLease(target.dagId, 'run', 'running');
      assert.ok(parentLease);
      assert.ok(oldLease);
      const now = new Date();
      await store.claimNextTaskWorkload('worker', target.workload.queue, now, new Date(now.getTime() + 60_000));
      assert.equal(await store.resetDagRunForTrigger(target.dagId, 'missing', {
        dagId: parent.dagId, runId: 'run', executionLease: parentLease,
      }), false);
      assert.equal(await store.resetDagRunForTrigger(target.dagId, 'run', {
        dagId: parent.dagId, runId: 'run', executionLease: parentLease,
      }, true), true);
      assert.equal((await store.getDagRun(target.dagId, 'run')).state, 'queued');
      assert.equal((await store.getTaskInstance(target.dagId, 'run', 'work', -1)).state, 'none');
      assert.equal((await store.getTaskWorkload(target.workload.workloadId)).state, 'cancelling');
      assert.equal((await store.getTaskWorkload(parent.workload.workloadId)).state, 'queued');
      assert.equal(await store.renewDagRunExecutionLease(target.dagId, 'run', oldLease), false);
      assert.equal(await store.claimDagRunExecutionLease(target.dagId, 'run', 'queued'), null);
      assert.equal(await store.db.selectFrom('dag_run_execution_leases').select('token')
        .where('dag_id', '=', target.dagId).where('run_id', '=', 'run').executeTakeFirst(), undefined);
      assert.equal(await store.finishTaskWorkload(target.workload.workloadId, 'worker', 'cancelled', ''), true);
      assert.ok(await store.claimDagRunExecutionLease(target.dagId, 'run', 'queued'));
    } finally {
      try { for (const dagId of dags) await store.deleteDagDefinition(dagId); } finally { await store.close(); }
    }
  });
}
