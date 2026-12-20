import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import { createPostgresMetadataStore, createSqliteMetadataStore, DAG, LocalExecutor, task } from '../dist/index.js';

for (const dialect of ['sqlite', 'postgres']) {
  test(`${dialect} resumes a stale scheduled task with the current unversioned settings`, {
    skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL,
    timeout: 30_000,
  }, async () => {
    const store = dialect === 'sqlite' ? createSqliteMetadataStore(':memory:')
      : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
    const dagId = 'resume_settings_' + randomUUID();
    const original = new DAG({ dagId, disableBundleVersioning: true, tasks: [
      task('work', () => 'original', { queue: 'old', retries: 1 }),
    ] });
    const attempts = [];
    const updated = new DAG({ dagId, disableBundleVersioning: true, tasks: [
      task('work', ({ taskInstance, tryNumber }) => {
        attempts.push(tryNumber);
        if (tryNumber < 5) throw new Error('Try again');
        return { queue: taskInstance.queue, poolSlots: taskInstance.poolSlots, maxTries: taskInstance.maxTries };
      }, { queue: 'new', poolSlots: 2, retries: 3, retryDelayMs: 0 }),
    ] });
    const executor = new LocalExecutor({ metadataStore: store });
    try {
      const first = await executor.run(original, { runId: 'run' });
      await store.clearTaskInstances(first.taskInstances);
      const stale = await store.getTaskInstance(dagId, 'run', 'work');
      await store.saveDagDefinition(updated.toDefinition());
      await store.refreshUnversionedDagRunVersions();
      const record = await store.getDagRunRecord(dagId, 'run');
      assert.notEqual(stale.dagVersionId, record.dagRun.executionDagVersionId);

      await store.saveTaskInstance({ ...stale, state: 'scheduled' });
      const result = await executor.runPersisted(updated, record);
      assert.equal(result.dagRun.state, 'success');
      assert.deepEqual(attempts, [2, 3, 4, 5]);
      const instance = result.taskInstances.find((item) => item.taskId === 'work');
      assert.deepEqual(instance.result, { queue: 'new', poolSlots: 2, maxTries: 5 });
      assert.equal(instance.dagVersionId, record.dagRun.executionDagVersionId);
    } finally {
      try { await store.deleteDagDefinition(dagId); } finally { await store.close(); }
    }
  });
}
