import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import { DAG, LocalExecutor, createPostgresMetadataStore, createSqliteMetadataStore, sensor, task } from '../dist/index.js';

for (const dialect of ['memory', 'sqlite', 'postgres']) {
  test(`${dialect} preserves cancellation before tasks are scheduled`, {
    skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL, timeout: 30_000,
  }, async () => {
    const store = dialect === 'memory' ? null : dialect === 'sqlite' ? createSqliteMetadataStore(':memory:')
      : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
    const dagId = 'cancel_' + randomUUID();
    let calls = 0;
    const dag = new DAG({ dagId, tasks: [task('work', () => ++calls)] });
    const executor = new LocalExecutor(store === null ? {} : { metadataStore: store });
    const reason = new Error('Execution ownership was lost.');
    try {
      const running = executor.run(dag, { runId: 'run' });
      assert.equal(executor.cancelDagRun(dagId, 'run', reason), true);
      await assert.rejects(running, (error) => error === reason);
      assert.equal(calls, 0);
      if (store !== null) assert.notEqual((await store.getDagRun(dagId, 'run'))?.state, 'failed');
    } finally {
      if (store !== null) {
        try { await store.deleteDagDefinition(dagId); } finally { await store.close(); }
      }
    }
  });

  test(`${dialect} does not retry or fail a task when its run is cancelled`, {
    skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL, timeout: 30_000,
  }, async () => {
    const store = dialect === 'memory' ? null : dialect === 'sqlite' ? createSqliteMetadataStore(':memory:')
      : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
    const dagId = 'cancel_active_' + randomUUID();
    let started, attempts = 0, callbacks = 0;
    const ready = new Promise((resolve) => { started = resolve; });
    const work = task('work', () => {
      attempts += 1;
      started();
      return new Promise(() => {});
    }, { retries: 2, onRetryCallback: () => { callbacks += 1; }, onFailureCallback: () => { callbacks += 1; } });
    const dag = new DAG({ dagId, tasks: [work] });
    const executor = new LocalExecutor(store === null ? {} : { metadataStore: store });
    const reason = new Error('Execution ownership was lost.');
    try {
      const running = executor.run(dag, { runId: 'run' });
      await ready;
      assert.equal(executor.cancelDagRun(dagId, 'run', reason), true);
      await assert.rejects(running, (error) => error === reason);
      assert.equal(attempts, 1);
      assert.equal(callbacks, 0);
      if (store !== null) assert.equal((await store.getTaskInstance(dagId, 'run', 'work'))?.state, 'skipped');
    } finally {
      if (store !== null) {
        try { await store.deleteDagDefinition(dagId); } finally { await store.close(); }
      }
    }
  });
}

for (const kind of ['task', 'sensor']) {
  test(`cancel ${kind} after scheduling and before slot admission`, {timeout: 15000}, async () => {
    const store = createSqliteMetadataStore(':memory:');
    const dagId = 'scheduled_cancel_' + randomUUID();
    let calls = 0, cancelled = false;
    const work = kind === 'task' ? task('work', () => ++calls) : sensor('work', () => { calls++; return true; });
    const dag = new DAG({ dagId, tasks: [work] });
    const executor = new LocalExecutor({ metadataStore: store });
    const reason = new Error('Run cancelled before admission');
    const original = store.recordTaskInstanceState.bind(store);
    store.recordTaskInstanceState = async (...args) => {
      const result = await original(...args);
      if (args[1].state === 'scheduled' && !cancelled) {
        cancelled = executor.cancelDagRun(dagId, 'run', reason);
      }
      return result;
    };
    try {
      await assert.rejects(executor.run(dag, { runId: 'run' }), error => error === reason);
      assert.equal(cancelled, true);
      assert.equal(calls, 0);
      assert.equal((await store.getTaskInstance(dagId, 'run', 'work')).state, 'skipped');
    } finally { await store.close(); }
  });
}

test('task keeps an externally finalized result when the run is cancelled', {timeout: 15000}, async () => {
  const store = createSqliteMetadataStore(':memory:');
  let started, calls = 0;
  const ready = new Promise(resolve => { started = resolve; });
  const dag = new DAG({ dagId: 'finalized_task_' + randomUUID(), tasks: [task('work', () => {
    calls++; started(); return new Promise(() => {});
  }, { retries: 2 })] });
  const executor = new LocalExecutor({ metadataStore: store });
  const reason = new Error('Run cancelled');
  const running = executor.run(dag, { runId: 'run' });
  try {
    await ready;
    const instance = await store.getTaskInstance(dag.dagId, 'run', 'work');
    assert.equal((await store.patchTaskInstances([], [instance], { newState: 'success' })).state, 'updated');
    assert.equal(executor.cancelDagRun(dag.dagId, 'run', reason), true);
    await assert.rejects(running, error => error === reason);
    assert.equal((await store.getTaskInstance(dag.dagId, 'run', 'work')).state, 'success');
    assert.equal(calls, 1);
  } finally {
    executor.cancelDagRun(dag.dagId, 'run', reason);
    await running.catch(() => {});
    await store.close();
  }
});
