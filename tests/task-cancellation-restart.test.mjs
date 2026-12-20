import assert from 'node:assert/strict';
import test from 'node:test';
import { createSqliteMetadataStore, DAG, LocalExecutor, task } from '../dist/index.js';
import { inlineTaskRunner, TaskExecutionCancelledError } from '../dist/executor/task-runner.js';

for (const persisted of [false, true]) {
  test(`a cancelled task attempt restarts without cancelling its DAG (persisted: ${persisted})`, {
    timeout: 30_000,
  }, async () => {
    const store = persisted ? createSqliteMetadataStore(':memory:') : undefined;
    let attempts = 0;
    const runner = {
      async run(...args) {
        if (++attempts === 1) throw new TaskExecutionCancelledError();
        return await inlineTaskRunner.run(...args);
      },
    };
    const dag = new DAG({ dagId: 'restart_attempt', tasks: [task('work', () => 'done')] });
    try {
      const executor = new LocalExecutor({ taskRunner: runner, ...(store === undefined ? {} : { metadataStore: store }) });
      const cancelled = await executor.run(dag, { runId: 'run' });
      assert.equal(cancelled.dagRun.state, 'queued');
      assert.ok(cancelled.events.some((event) => event.type === 'task_instance_state' && event.state === 'restarting'));
      if (store !== undefined) assert.equal((await store.getDagRun(dag.dagId, 'run')).state, 'queued');
      const result = store === undefined ? await executor.run(dag, { runId: 'run' })
        : await executor.runPersisted(dag, await store.getDagRunRecord(dag.dagId, 'run'));
      assert.equal(result.dagRun.state, 'success');
      assert.equal(result.taskInstances[0].result, 'done');
      assert.equal(attempts, 2);
      if (store !== undefined) assert.equal((await store.getTaskInstance(dag.dagId, 'run', 'work')).state, 'success');
    } finally { await store?.close(); }
  });
}
