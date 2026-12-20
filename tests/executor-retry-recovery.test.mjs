import assert from 'node:assert/strict';
import test from 'node:test';
import { createSqliteMetadataStore, DAG, LocalExecutor, sensor, task, TaskFailedError } from '../dist/index.js';
import { inlineTaskRunner } from '../dist/executor/task-runner.js';

for (const kind of ['retry', 'reschedule']) {
  test(`a resumed ${kind} honors its persisted next run time`, { timeout: 20_000 }, async () => {
    const store = createSqliteMetadataStore(':memory:');
    const calls = [];
    const work = () => { calls.push(Date.now()); return true; };
    const node = kind === 'retry' ? task('work', work, { retries: 1 })
      : sensor('work', work, { mode: 'reschedule', timeoutMs: 60_000 });
    const dag = new DAG({ dagId: 'future_' + kind, tasks: [node] });
    const executor = new LocalExecutor({ metadataStore: store });
    try {
      await executor.run(dag, { runId: 'run' });
      const nextRunAt = new Date(Date.now() + 1000);
      await store.db.updateTable('dag_runs').set({ state: 'running', end_date: null })
        .where('dag_id', '=', dag.dagId).where('run_id', '=', 'run').execute();
      await store.db.updateTable('task_instances').set({
        state: kind === 'retry' ? 'up_for_retry' : 'up_for_reschedule',
        try_number: 1, end_date: null, duration_ms: null, next_run_at: nextRunAt.toISOString(),
      }).where('dag_id', '=', dag.dagId).where('run_id', '=', 'run').execute();
      const result = await executor.resumePersisted(dag, await store.getDagRunRecord(dag.dagId, 'run'), []);
      assert.equal(result.dagRun.state, 'success');
      assert.equal(result.taskInstances[0].state, 'success');
      assert.equal(calls.length, 2);
      assert.ok(calls[1] >= +nextRunAt);
    } finally { await store.close(); }
  });
}

for (const started of [false, true]) {
  test(`an exhausted persisted retry fails without running again (started: ${started})`, async () => {
    const store = createSqliteMetadataStore(':memory:');
    let attempts = 0;
    const dag = new DAG({ dagId: 'exhausted_retry', tasks: [
      task('work', () => { attempts++; throw new Error('Previous attempt failed.'); }),
    ] });
    const executor = new LocalExecutor({ metadataStore: store });
    try {
      await executor.run(dag, { runId: 'run' });
      const now = new Date();
      const start = new Date(+now - 1000);
      await store.db.updateTable('dag_runs').set({ state: 'running', end_date: null })
        .where('dag_id', '=', dag.dagId).where('run_id', '=', 'run').execute();
      await store.db.updateTable('task_instances').set({
        state: 'up_for_retry', try_number: 2, max_tries: 1,
        start_date: started ? start.toISOString() : null, end_date: null, duration_ms: null,
        next_run_at: start.toISOString(),
      }).where('dag_id', '=', dag.dagId).where('run_id', '=', 'run').execute();
      const result = await executor.resumePersisted(dag, await store.getDagRunRecord(dag.dagId, 'run'), []);
      const [instance] = result.taskInstances;
      assert.equal(result.dagRun.state, 'failed');
      assert.equal(instance.state, 'failed');
      assert.equal(instance.tryNumber, 2);
      assert.equal(instance.error.message, 'Previous attempt failed.');
      assert.equal(attempts, 1);
      assert.ok(instance.endDate instanceof Date);
      if (started) assert.ok(instance.durationMs >= 1000);
      else assert.equal(instance.durationMs, 0);
      assert.equal((await store.getTaskInstance(dag.dagId, 'run', 'work')).state, 'failed');
    } finally { await store.close(); }
  });
}

for (const waitsForCancellation of [false, true]) {
  test(`synchronous runner errors follow retry and terminal rules (waits: ${waitsForCancellation})`, async () => {
    const store = createSqliteMetadataStore(':memory:');
    const attempts = new Map();
    const runner = {
      waitsForCancellation,
      run(...args) {
        const id = args[0].taskId;
        const attempt = (attempts.get(id) ?? 0) + 1;
        attempts.set(id, attempt);
        if (id === 'fatal_sensor' || id === 'fatal_task') throw new TaskFailedError('fatal input');
        if (attempt === 1) throw new Error('temporary failure');
        return inlineTaskRunner.run(...args);
      },
    };
    const options = { retries: 2, retryDelayMs: 0 };
    const dag = new DAG({ dagId: 'sync_errors', tasks: [
      task('retry', () => 'done', options),
      task('fatal_task', () => assert.fail('fatal task ran'), options),
      sensor('fatal_sensor', () => assert.fail('fatal sensor ran'), { ...options, mode: 'poke' }),
    ] });
    try {
      const result = await new LocalExecutor({ metadataStore: store, taskRunner: runner }).run(dag, { runId: 'run' });
      assert.equal(result.dagRun.state, 'failed');
      const instances = new Map(result.taskInstances.map((instance) => [instance.taskId, instance]));
      assert.equal(instances.get('retry').result, 'done');
      assert.equal(instances.get('retry').tryNumber, 2);
      for (const id of ['fatal_task', 'fatal_sensor']) {
        assert.equal(instances.get(id).state, 'failed');
        assert.equal(instances.get(id).error.message, 'fatal input');
        assert.equal(attempts.get(id), 1);
      }
      assert.equal(attempts.get('retry'), 2);
    } finally { await store.close(); }
  });
}
