import assert from 'node:assert/strict';
import test from 'node:test';
import { createSqliteMetadataStore, DAG, LocalExecutor, skipTask, task } from '../dist/index.js';
import { inlineTaskRunner } from '../dist/executor/task-runner.js';

for (const persisted of [false, true]) {
  test(`callback failures preserve task and DAG outcomes (persisted: ${persisted})`, async (t) => {
    const store = persisted ? createSqliteMetadataStore(':memory:') : undefined;
    const messages = [];
    const events = [];
    t.mock.method(console, 'error', (message) => messages.push(message));
    const callbacks = (name) => [
      () => { throw name === 'retry' ? 'callback rejected' : new Error(name + ' callback rejected'); },
      (context) => { events.push([name, context.taskId]); },
    ];
    const retry = task('retry', ({ tryNumber }) => {
      if (tryNumber === 1) throw new Error('retry task');
      return 'done';
    }, {
      retries: 1, retryDelayMs: 0, onExecuteCallback: callbacks('execute'),
      onRetryCallback: callbacks('retry'), onSuccessCallback: callbacks('success'),
    });
    const skip = task('skip', () => skipTask('requested'), { onSkippedCallback: callbacks('skipped') });
    const fail = task('fail', () => { throw new Error('task failed'); }, { onFailureCallback: callbacks('failure') });
    const failedDag = new DAG({ dagId: 'callback_errors_failed', tasks: [retry, skip, fail],
      onFailureCallback: callbacks('dag_failure') });
    const successDag = new DAG({ dagId: 'callback_errors_success', tasks: [task('ok', () => 1)],
      onSuccessCallback: callbacks('dag_success') });
    try {
      const executor = new LocalExecutor(store === undefined ? {} : { metadataStore: store });
      const failed = await executor.run(failedDag, { runId: 'failed' });
      const success = await executor.run(successDag, { runId: 'success' });
      assert.equal(failed.dagRun.state, 'failed');
      assert.equal(success.dagRun.state, 'success');
      assert.deepEqual(Object.fromEntries(failed.taskInstances.map(({ taskId, state }) => [taskId, state])),
        { retry: 'success', skip: 'skipped', fail: 'failed' });
      assert.deepEqual(events.map(([name]) => name).sort(),
        ['execute', 'execute', 'retry', 'success', 'skipped', 'failure', 'dag_failure', 'dag_success'].sort());
      assert.equal(messages.length, 8);
      assert.ok(messages.some((message) => message.includes('on_retry_callback failed') && message.includes('callback rejected')));
      assert.ok(messages.some((message) => message.includes('DAG on_failure_callback failed')));
      assert.ok(messages.some((message) => message.includes('DAG on_success_callback failed')));
      if (store !== undefined) {
        const logs = await store.listTaskInstanceLogRecords(failedDag.dagId, 'failed', 'retry', -1, 1);
        assert.ok(logs.items.some((log) => log.content.includes('on_execute_callback failed')));
      }
    } finally { await store?.close(); }
  });
}

for (const outcome of ['success', 'failed']) {
  test(`resumed ${outcome} runs build callback context from persisted tasks`, async () => {
    const store = createSqliteMetadataStore(':memory:');
    let taskCalls = 0;
    const callbacks = [];
    const callback = (context) => {
      callbacks.push([context.taskId, context.reason, context.taskInstance.state]);
      context.xcom.push('callback_count', callbacks.length);
    };
    const work = task('work', () => {
      taskCalls++;
      if (outcome === 'failed') throw new Error('expected failure');
      return 'done';
    });
    const dag = new DAG({ dagId: 'resumed_callbacks', tasks: [work],
      ...(outcome === 'failed' ? { onFailureCallback: callback } : { onSuccessCallback: callback }) });
    const executor = new LocalExecutor({ metadataStore: store });
    try {
      assert.equal((await executor.run(dag, { runId: 'run' })).dagRun.state, outcome);
      await store.db.updateTable('dag_runs').set({ state: 'running', end_date: null })
        .where('dag_id', '=', dag.dagId).where('run_id', '=', 'run').execute();
      const record = await store.getDagRunRecord(dag.dagId, 'run');
      const resumed = await executor.resumePersisted(dag, record, []);
      assert.equal(resumed.dagRun.state, outcome);
      assert.equal(taskCalls, 1);
      const taskState = outcome === 'failed' ? 'failed' : 'success';
      assert.deepEqual(callbacks, [['work', outcome, taskState], ['work', outcome, taskState]]);
      assert.equal(await store.getXCom(dag.dagId, 'run', 'work', 'callback_count', -1), 2);
    } finally { await store.close(); }
  });
}

for (const persisted of [false, true]) {
  test(`runner callback dispatch failures preserve outcomes (persisted: ${persisted})`, async (t) => {
    const store = persisted ? createSqliteMetadataStore(':memory:') : undefined;
    const calls = [], messages = [];
    t.mock.method(console, 'error', (message) => messages.push(message));
    const runner = {
      run: (...args) => inlineTaskRunner.run(...args),
      async runTaskCallbacks(task, type) { calls.push(['task', task.taskId, type]); throw new Error('task callback unavailable'); },
      async runDagCallbacks(dag, _task, type) { calls.push(['dag', dag.dagId, type]); throw new Error('DAG callback unavailable'); },
    };
    const callback = () => assert.fail('runner owns callbacks');
    const dag = new DAG({ dagId: 'dispatch', tasks: [task('work', () => 'done', { onSuccessCallback: callback })],
      onSuccessCallback: callback });
    try {
      const result = await new LocalExecutor({ taskRunner: runner, ...(store ? { metadataStore: store } : {}) })
        .run(dag, { runId: 'run' });
      assert.equal(result.dagRun.state, 'success');
      assert.equal(result.taskInstances[0].result, 'done');
      assert.deepEqual(calls, [['task', 'work', 'success'], ['dag', 'dispatch', 'success']]);
      assert.ok(messages.some((message) => message.includes('task callback unavailable')));
      assert.ok(messages.some((message) => message.includes('DAG callback unavailable')));
    } finally { await store?.close(); }
  });
}
