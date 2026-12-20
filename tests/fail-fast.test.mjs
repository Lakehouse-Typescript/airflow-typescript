import assert from 'node:assert/strict';
import test from 'node:test';
import { randomUUID } from 'node:crypto';
import { AirflowApiServer, createPostgresMetadataStore, createSqliteMetadataStore, DAG, LocalExecutor, task, timeTrigger } from '../dist/index.js';
import { deserializeDAGDefinition } from '../dist/dag-serialization.js';

const deferred = () => {
  let resolve;
  const promise = new Promise((done) => { resolve = done; });
  return { promise, resolve };
};

test('fail-fast validates trigger rules and survives serialization', () => {
  assert.throws(() => new DAG({ dagId: 'invalid', failFast: 'yes', tasks: [] }), /failFast/);
  assert.throws(() => new DAG({ dagId: 'invalid', failFast: true,
    tasks: [task('work', () => 1, { triggerRule: 'all_done' })] }), /all_success/);
  const dag = new DAG({ dagId: 'valid', failFast: true, tasks: [task('work', () => 1)] });
  assert.equal(deserializeDAGDefinition(dag.toDefinition()).failFast, true);
});

for (const persisted of [false, true]) {
  test(`fail-fast stops running work and preserves teardown (${persisted ? 'stored' : 'local'})`, { timeout: 10000 }, async () => {
    const store = persisted ? createSqliteMetadataStore(':memory:') : null;
    const api = store ? new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false }) : null;
    const started = deferred();
    let aborted = false;
    let cleaned = false;
    const setup = task('setup', () => 'ready').asSetup();
    const running = task('running', async ({ signal }) => {
      started.resolve();
      await new Promise((resolve) => signal.addEventListener('abort', () => { aborted = true; resolve(); }, { once: true }));
      return 'late';
    }).dependsOn(setup);
    const failure = task('failure', async () => { await started.promise; throw new Error('failed'); }).dependsOn(setup);
    const pending = task('pending', () => assert.fail('pending task ran')).dependsOn(failure);
    const cleanup = task('cleanup', () => { cleaned = true; }).dependsOn(running, pending).asTeardown({ setups: setup });
    const dag = new DAG({ dagId: 'fail_fast', failFast: true, tasks: [setup, running, failure, pending, cleanup] });
    try {
      const result = await new LocalExecutor(store ? { metadataStore: store } : {}).run(dag, { runId: 'run' });
      const states = Object.fromEntries(result.taskInstances.map((instance) => [instance.taskId, instance.state]));
      assert.equal(result.dagRun.state, 'failed');
      assert.deepEqual(states, { setup: 'success', running: 'failed', failure: 'failed', pending: 'skipped', cleanup: 'success' });
      assert.equal(aborted, true);
      assert.equal(cleaned, true);
      if (api) {
        const response = await api.app.inject({ method: 'GET', url: '/api/v2/dags/fail_fast/details',
          headers: { authorization: 'Bearer test' } });
        assert.equal(response.json().fail_fast, true);
      }
    } finally { await api?.close(); await store?.close(); }
  });
}

test('retries do not trigger fail-fast before the final failure', async () => {
  let attempts = 0;
  const work = task('work', () => { if (++attempts === 1) throw new Error('retry'); return 1; },
    { retries: 1, retryDelayMs: 0 });
  const next = task('next', () => 2).dependsOn(work);
  const result = await new LocalExecutor().run(new DAG({ dagId: 'retry', failFast: true, tasks: [work, next] }));
  assert.equal(result.dagRun.state, 'success');
  assert.equal(attempts, 2);
  assert.equal(result.taskInstances.find((instance) => instance.taskId === 'next').state, 'success');
});

test('fail-fast interrupts work while the failure callback is still running', { timeout: 10000 }, async () => {
  const started = deferred();
  const stopped = deferred();
  const finishCallback = deferred();
  const running = task('running', async ({ signal }) => {
    started.resolve();
    await new Promise((resolve) => signal.addEventListener('abort', () => { stopped.resolve(); resolve(); }, { once: true }));
  });
  const failure = task('failure', async () => { await started.promise; throw new Error('failed'); }, {
    onFailureCallback: () => finishCallback.promise,
  });
  const pending = task('pending', () => assert.fail('pending task ran')).dependsOn(failure);
  const run = new LocalExecutor().run(new DAG({ dagId: 'callback_stop', failFast: true, tasks: [running, failure, pending] }));
  try {
    await stopped.promise;
  } finally { finishCallback.resolve(); }
  const result = await run;
  assert.equal(result.dagRun.state, 'failed');
  assert.equal(result.taskInstances.find((instance) => instance.taskId === 'pending').state, 'skipped');
});

test('fail-fast waits for a stopping runner before dependent teardown', { timeout: 10000 }, async () => {
  const started = deferred();
  const stopping = deferred();
  const finishStop = deferred();
  let cleaned = false;
  const runner = {
    waitsForCancellation: true,
    async run(task, _context, _args, signal) {
      if (task.taskId === 'running') {
        started.resolve();
        await new Promise((resolve) => signal.addEventListener('abort', resolve, { once: true }));
        stopping.resolve();
        await finishStop.promise;
      } else if (task.taskId === 'failure') {
        await started.promise;
        throw new Error('failed');
      } else if (task.taskId === 'cleanup') cleaned = true;
    },
  };
  const running = task('running', () => 1);
  const failure = task('failure', () => 1);
  const cleanup = task('cleanup', () => 1).dependsOn(running, failure).asTeardown();
  const run = new LocalExecutor({ taskRunner: runner }).run(new DAG({ dagId: 'runner_stop', failFast: true,
    tasks: [running, failure, cleanup] }));
  try {
    await stopping.promise;
    assert.equal(cleaned, false);
  } finally { finishStop.resolve(); }
  const result = await run;
  assert.equal(result.dagRun.state, 'failed');
  assert.equal(cleaned, true);
});

test('fail-fast skips deferred tasks and clears their trigger', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const cleanupStarted = deferred();
  const finishCleanup = deferred();
  const deferredTask = task('deferred', (context) => context.defer(timeTrigger(new Date('2099-01-01'))));
  const failure = task('failure', async () => {
    for (let i = 0; i < 200; i++) {
      if ((await store.getTaskInstance('deferred_stop', 'run', 'deferred', -1))?.state === 'deferred') break;
      await new Promise((resolve) => setTimeout(resolve, 5));
    }
    throw new Error('failed');
  });
  const cleanup = task('cleanup', async () => { cleanupStarted.resolve(); await finishCleanup.promise; })
    .dependsOn(deferredTask, failure).asTeardown();
  const run = new LocalExecutor({ metadataStore: store }).run(
    new DAG({ dagId: 'deferred_stop', failFast: true, tasks: [deferredTask, failure, cleanup] }), { runId: 'run' });
  try {
    await cleanupStarted.promise;
    const trigger = await store.db.selectFrom('task_triggers').select('state')
      .where('dag_id', '=', 'deferred_stop').where('task_id', '=', 'deferred').executeTakeFirstOrThrow();
    assert.equal(trigger.state, 'consumed');
    finishCleanup.resolve();
    const result = await run;
    assert.equal(result.dagRun.state, 'failed');
    assert.equal(result.taskInstances.find((instance) => instance.taskId === 'deferred').state, 'skipped');
    assert.equal((await store.getTaskInstance('deferred_stop', 'run', 'deferred', -1)).trigger ?? null, null);
  } finally { finishCleanup.resolve(); await run.catch(() => {}); await store.close(); }
});

test('fail-fast observes externally failed task instances', { timeout: 10000 }, async () => {
  const store = createSqliteMetadataStore(':memory:');
  const bothStarted = deferred();
  let count = 0;
  let stopped = 0;
  const wait = async ({ signal }) => {
    if (++count === 2) bothStarted.resolve();
    await new Promise((resolve) => signal.addEventListener('abort', () => { stopped++; resolve(); }, { once: true }));
  };
  const first = task('first', wait);
  const second = task('second', wait);
  const pending = task('pending', () => assert.fail('pending task ran')).dependsOn(first, second);
  const run = new LocalExecutor({ metadataStore: store }).run(
    new DAG({ dagId: 'external_failure', failFast: true, tasks: [first, second, pending] }), { runId: 'run' });
  try {
    await bothStarted.promise;
    await store.db.updateTable('task_instances').set({ state: 'failed' })
      .where('dag_id', '=', 'external_failure').where('run_id', '=', 'run').where('task_id', '=', 'first').execute();
    const result = await run;
    assert.equal(result.dagRun.state, 'failed');
    assert.equal(stopped, 2);
    assert.equal(result.taskInstances.find((instance) => instance.taskId === 'second').state, 'failed');
    assert.equal(result.taskInstances.find((instance) => instance.taskId === 'pending').state, 'skipped');
  } finally { await store.close(); }
});

test('PostgreSQL persists fail-fast outcomes', { skip: !process.env.AIRFLOW_TEST_POSTGRES_URL }, async () => {
  const store = createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
  const dagId = `fail_fast_${randomUUID()}`;
  const failure = task('failure', () => { throw new Error('failed'); });
  const pending = task('pending', () => assert.fail('pending task ran')).dependsOn(failure);
  try {
    const result = await new LocalExecutor({ metadataStore: store }).run(
      new DAG({ dagId, failFast: true, tasks: [failure, pending] }), { runId: 'run' });
    assert.equal(result.dagRun.state, 'failed');
    assert.equal((await store.getTaskInstance(dagId, 'run', 'pending')).state, 'skipped');
  } finally {
    try { await store.deleteDagDefinition(dagId); } finally { await store.close(); }
  }
});
