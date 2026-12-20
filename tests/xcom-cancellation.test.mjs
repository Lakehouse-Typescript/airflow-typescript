import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import {
  createPostgresMetadataStore, createSqliteMetadataStore, DAG, LocalExecutor, task,
} from '../dist/index.js';

for (const dialect of ['memory', 'sqlite', 'postgres']) {
  test(`${dialect} rejects XCom writes from a timed-out attempt`, {
    skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL,
    timeout: 30_000,
  }, async () => {
    const store = dialect === 'memory' ? null : dialect === 'sqlite'
      ? createSqliteMetadataStore(':memory:')
      : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
    const dagId = 'cancel_xcom_' + randomUUID();
    let release;
    let finishLate;
    let results;
    const gate = new Promise((resolve) => { release = resolve; });
    const lateFinished = new Promise((resolve) => { finishLate = resolve; });
    const work = task('work', async (context) => {
      if (context.tryNumber === 1) {
        await gate;
        results = await Promise.allSettled([
          Promise.resolve().then(() => context.xcom.push('late_sync', 'old')),
          context.xcom.pushAsync('late_async', 'old'),
          context.client.setXCom({ key: 'late_client', value: 'old' }),
        ]);
        finishLate();
        return 'old';
      }
      release();
      await lateFinished;
      context.xcom.push('fresh', 'new');
      return 'new';
    }, { executionTimeoutMs: 5_000, retries: 1, retryDelayMs: 0 });
    const report = task('report', ({ xcom }) => [
      xcom.pull('work', 'late_sync') ?? null,
      xcom.pull('work', 'late_async') ?? null,
      xcom.pull('work', 'late_client') ?? null,
      xcom.pull('work', 'fresh'),
    ]).dependsOn(work);
    try {
      const result = await new LocalExecutor({ metadataStore: store }).run(new DAG({ dagId, tasks: [work, report] }), { runId: 'run' });
      assert.equal(result.dagRun.state, 'success');
      assert.deepEqual(result.taskInstances.find((instance) => instance.taskId === 'report').result, [null, null, null, 'new']);
      assert.deepEqual(results.map((entry) => entry.status), ['rejected', 'rejected', 'rejected']);
      assert.ok(results.every((entry) => entry.reason.name === 'TaskExecutionTimeoutError'));
    } finally {
      release();
      try {
        if (dialect === 'postgres') await store.deleteDagDefinition(dagId);
      } finally {
        await store?.close();
      }
    }
  });
}
