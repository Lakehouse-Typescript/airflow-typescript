import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import {
  createPostgresMetadataStore, createSqliteMetadataStore, DAG, LocalExecutor, RetryDecision,
  TaskInstanceLostError, task, taskGroup,
} from '../dist/index.js';

for (const dialect of ['sqlite', 'postgres']) {
  test(`${dialect} recovers interrupted loop tasks with their iteration context`, {
    skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL, timeout: 30_000,
  }, async () => {
    const store = dialect === 'sqlite' ? createSqliteMetadataStore(':memory:')
      : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
    const dagId = 'loop_recovery_' + randomUUID();
    const callbacks = [];
    const group = taskGroup('loop', () => task('work', ({ loop }) => loop.index, {
      retries: 1,
      retryPolicy: { evaluate() { assert.fail('The runner should evaluate the policy.'); } },
      onRetryCallback: (context) => {
        callbacks.push([context.loop.index, context.loop.previous]);
        context.xcom.push('notice', 'retry ' + context.loop.index);
      },
    })).loop({ maxIterations: 2, until: ({ index }) => index === 2 });
    const dag = new DAG({ dagId, tasks: [group] });
    let lease;
    try {
      assert.equal((await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' })).dagRun.state, 'success');
      await store.db.updateTable('dag_runs').set({ state: 'running', end_date: null })
        .where('dag_id', '=', dagId).where('run_id', '=', 'run').execute();
      lease = await store.claimDagRunExecutionLease(dagId, 'run', 'running');
      assert.ok(lease);
      const record = await store.getDagRunRecord(dagId, 'run');
      const instances = (await store.listTaskInstances(dagId, 'run')).filter((item) => item.taskId === 'loop.work');
      const policies = [];
      const runner = {
        async run() {},
        async runRetryPolicy(_task, error, attempt, max, context) {
          assert.ok(error instanceof TaskInstanceLostError);
          assert.deepEqual([attempt, max], [1, 2]);
          policies.push([context.loop.index, context.loop.previous]);
          return RetryDecision.retry({ delayMs: 0 });
        },
      };
      const executor = new LocalExecutor({ metadataStore: store, taskRunner: runner });
      const prepare = executor.createInterruptedTaskRecovery(dag, record, lease, new AbortController().signal);
      for (const instance of instances.sort((a, b) => a.regionIndex - b.regionIndex)) {
        const interrupted = { ...instance, state: 'running', tryNumber: 1, maxTries: 2 };
        const recovery = await prepare(interrupted);
        assert.equal(recovery.decision.action, 'retry');
        await recovery.notify(interrupted, 'retry');
        assert.equal(await store.getXCom(dagId, 'run', 'loop.work', 'notice', -1, instance.regionId, instance.regionIndex),
          'retry ' + instance.regionIndex);
      }
      assert.deepEqual(policies, [[1, undefined], [2, 1]]);
      assert.deepEqual(callbacks, policies);
    } finally {
      if (lease) await store.releaseDagRunExecutionLease(dagId, 'run', lease);
      try { if (dialect === 'postgres') await store.deleteDagDefinition(dagId); } finally { await store.close(); }
    }
  });
}
