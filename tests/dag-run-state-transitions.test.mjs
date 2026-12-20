import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import { createPostgresMetadataStore, createSqliteMetadataStore, DAG, LocalExecutor, task } from '../dist/index.js';

for (const dialect of ['sqlite', 'postgres']) {
  test(`${dialect} resolves active tasks and workloads when changing DAG run state`, {
    skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL,
    timeout: 60_000,
  }, async () => {
    const store = dialect === 'sqlite' ? createSqliteMetadataStore(':memory:')
      : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
    const dagId = 'transitions_' + randomUUID();
    const states = ['running', 'up_for_reschedule', 'deferred', 'scheduled', 'queued', 'up_for_retry',
      'awaiting_input', 'restarting', 'none', 'success'];
    const tasks = states.map((_, index) => task('task_' + index, () => index));
    const cleanup = task('cleanup', () => 1).asTeardown();
    const dag = new DAG({ dagId, tasks: [...tasks, cleanup] });
    const executor = new LocalExecutor({ metadataStore: store });
    const start = async (runId) => {
      await executor.run(dag, { runId });
      await store.db.updateTable('dag_runs').set({ state: 'running', end_date: null })
        .where('dag_id', '=', dagId).where('run_id', '=', runId).execute();
      for (let index = 0; index < states.length; index++) {
        const instance = await store.getTaskInstance(dagId, runId, 'task_' + index, -1);
        await store.saveTaskInstance({ ...instance, state: states[index], endDate: null, durationMs: null });
      }
      const cleanupInstance = await store.getTaskInstance(dagId, runId, 'cleanup', -1);
      await store.saveTaskInstance({ ...cleanupInstance, state: 'none', endDate: null, durationMs: null });
    };
    const enqueue = async (runId, taskId) => {
      const instance = await store.getTaskInstance(dagId, runId, taskId, -1);
      const workload = { workloadId: randomUUID(), dagId, runId, taskId, mapIndex: -1,
        tryNumber: instance.tryNumber, queue: randomUUID(), bundleName: 'bundle',
        bundleVersion: 'a'.repeat(64), payload: 'work' };
      await store.enqueueTaskWorkload(workload);
      return workload;
    };
    try {
      await start('manual');
      const definitions = dag.toDefinition().tasks;
      await assert.rejects(store.setDagRunState(dagId, 'manual', 'success', definitions, new Date(NaN)), TypeError);
      await assert.rejects(store.setDagRunState(dagId, 'manual', 'failed', definitions, new Date(), { timedOut: 'yes' }), TypeError);
      const running = await enqueue('manual', 'task_0');
      const queued = await enqueue('manual', 'task_4');
      const now = new Date();
      await store.claimNextTaskWorkload('worker', running.queue, now, new Date(now.getTime() + 60_000));
      assert.equal(await store.setDagRunState(dagId, 'manual', 'success', definitions), 'updated');
      assert.equal((await store.getDagRun(dagId, 'manual')).state, 'running');
      assert.equal((await store.getTaskWorkload(running.workloadId)).state, 'cancelling');
      assert.equal((await store.getTaskWorkload(queued.workloadId)).state, 'cancelled');
      for (let index = 0; index < states.length; index++) {
        const instance = await store.getTaskInstance(dagId, 'manual', 'task_' + index, -1);
        assert.equal(instance.state, index < 3 || states[index] === 'success' ? 'success' : 'skipped');
      }
      const teardown = await store.getTaskInstance(dagId, 'manual', 'cleanup', -1);
      await store.saveTaskInstance({ ...teardown, state: 'success' });
      assert.equal(await store.setDagRunState(dagId, 'manual', 'success', definitions), 'updated');
      assert.equal((await store.getDagRun(dagId, 'manual')).state, 'success');

      await start('timeout');
      const expired = await enqueue('timeout', 'task_0');
      const claimedAt = new Date();
      await store.claimNextTaskWorkload('worker', expired.queue, claimedAt, new Date(claimedAt.getTime() + 60_000));
      await store.db.updateTable('task_workloads').set({ lease_expires_at: '2000-01-01T00:00:00.000Z' })
        .where('workload_id', '=', expired.workloadId).execute();
      assert.equal(await store.setDagRunState(dagId, 'timeout', 'failed', definitions), 'conflict');
      await store.db.deleteFrom('task_instances').where('dag_id', '=', dagId)
        .where('run_id', '=', 'timeout').where('task_id', '=', 'task_8').execute();
      assert.equal(await store.setDagRunState(dagId, 'timeout', 'failed', definitions, new Date(), { timedOut: true }), 'updated');
      assert.equal((await store.getTaskWorkload(expired.workloadId)).state, 'cancelled');
      assert.equal((await store.getTaskInstance(dagId, 'timeout', 'task_0', -1)).state, 'skipped');
      assert.equal((await store.getTaskInstance(dagId, 'timeout', 'task_8', -1)).state, 'skipped');
      assert.equal((await store.getTaskInstance(dagId, 'timeout', 'cleanup', -1)).state, 'skipped');
    } finally {
      try { await store.deleteDagDefinition(dagId); } finally { await store.close(); }
    }
  });
}
