import assert from 'node:assert/strict';
import { setTimeout as delay } from 'node:timers/promises';
import test from 'node:test';
import { AirflowApiServer, createSqliteMetadataStore, DAG, LocalExecutor, mappedTaskGroup, task, taskGroup } from '../dist/index.js';
import { getTeardownScopeTaskIdsByTaskId } from '../dist/setup-teardown.js';
import { deserializeDAGDefinition } from '../dist/dag-serialization.js';

async function until(check) {
  for (let attempt = 0; attempt < 500; attempt += 1) {
    if (await check()) return;
    await delay(10);
  }
  throw new Error('Timed out waiting for task state.');
}

for (const persisted of [false, true]) {
  test(`DAG run state uses effective leaves ${persisted ? 'with metadata' : 'in memory'}`, async () => {
    const store = persisted ? createSqliteMetadataStore(':memory:') : null;
    try {
      const execute = async (dag) => new LocalExecutor({ metadataStore: store ?? undefined }).run(dag, { runId: 'run' });
      const fail = () => { throw new Error('failed'); };

      const only = task('only', fail).asTeardown();
      const onlyDag = new DAG({ dagId: 'only_teardown', tasks: [only] });
      assert.deepEqual(onlyDag.runStateLeaves.map((task) => task.taskId), ['only']);
      assert.equal((await execute(onlyDag)).dagRun.state, 'failed');

      for (const optIn of [false, true]) {
        const work = task('work', fail);
        const cleanup = task('cleanup', () => 'done').dependsOn(work).asTeardown({ onFailureFailDagRun: optIn });
        const dag = new DAG({ dagId: 'cleanup_' + optIn, tasks: [work, cleanup] });
        assert.deepEqual(dag.runStateLeaves.map((task) => task.taskId), [optIn ? 'cleanup' : 'work']);
        assert.deepEqual(deserializeDAGDefinition(dag.toDefinition()).runStateLeaves.map((task) => task.taskId),
          [optIn ? 'cleanup' : 'work']);
        assert.equal((await execute(dag)).dagRun.state, optIn ? 'success' : 'failed');

        const successful = task('work', () => 'done');
        const failedCleanup = task('cleanup', fail).dependsOn(successful).asTeardown({ onFailureFailDagRun: optIn });
        const cleanupDag = new DAG({ dagId: 'failed_cleanup_' + optIn, tasks: [successful, failedCleanup] });
        assert.equal((await execute(cleanupDag)).dagRun.state, optIn ? 'failed' : 'success');
      }

      const cleanup = task('cleanup', fail).asTeardown({ onFailureFailDagRun: true });
      const final = task('final', () => 'done', { triggerRule: 'all_done' }).dependsOn(cleanup);
      const dag = new DAG({ dagId: 'after_cleanup', tasks: [cleanup, final] });
      assert.deepEqual(dag.runStateLeaves.map((task) => task.taskId), ['final']);
      assert.equal((await execute(dag)).dagRun.state, 'success');
    } finally {
      await store?.close();
    }
  });
}

test('teardown waits for indirect work in its scope while unrelated work can continue', { timeout: 15_000 }, async () => {
  const store = createSqliteMetadataStore(':memory:');
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'token', logger: false });
  let releaseInside, releaseOutside, running;
  const insideGate = new Promise((resolve) => { releaseInside = resolve; });
  const outsideGate = new Promise((resolve) => { releaseOutside = resolve; });
  try {
    const setup = task('setup', () => 'ready').asSetup();
    const fast = task('fast', () => 'done').dependsOn(setup);
    const inside = task('inside', async () => { await insideGate; return 'done'; }).dependsOn(setup);
    const outside = task('outside', async () => { await outsideGate; return 'done'; });
    const join = task('join', () => 'joined', { triggerRule: 'one_success' }).dependsOn(fast, inside, outside);
    const teardown = task('teardown', () => 'released').dependsOn(join).asTeardown({ setups: setup });
    const dag = new DAG({ dagId: 'scope', tasks: [setup, fast, inside, outside, join, teardown] });
    assert.deepEqual(dag.getTeardownScopeTasks('teardown').map((item) => item.taskId), ['fast', 'inside']);
    assert.deepEqual(getTeardownScopeTaskIdsByTaskId(dag.toDefinition().tasks).get('teardown'), ['fast', 'inside']);
    running = new LocalExecutor({ metadataStore: store, maxConcurrency: 8 }).run(dag, { runId: 'run' });
    const state = async (id) => (await store.getTaskInstance('scope', 'run', id, -1))?.state;
    await until(async () => await state('join') === 'success' && await state('inside') === 'running');
    assert.notEqual(await state('teardown'), 'running');
    assert.notEqual(await state('teardown'), 'success');
    releaseInside();
    await until(async () => await state('teardown') === 'success');
    assert.equal(await state('outside'), 'running');
    releaseOutside();
    await running;
    await store.db.updateTable('task_instances').set({ state: 'running' })
      .where('dag_id', '=', 'scope').where('run_id', '=', 'run').where('task_id', '=', 'inside').execute();
    await store.db.updateTable('task_instances').set({ state: 'scheduled' })
      .where('dag_id', '=', 'scope').where('run_id', '=', 'run').where('task_id', '=', 'teardown').execute();
    const response = await api.app.inject({
      method: 'GET', url: '/api/v2/dags/scope/dagRuns/run/taskInstances/teardown/dependencies',
      headers: { authorization: 'Bearer token' },
    });
    assert.equal(response.statusCode, 200, response.body);
    assert.ok(response.json().dependencies.some((dep) => dep.name === 'Trigger Rule' && /teardown scope/.test(dep.reason)));
  } finally {
    releaseInside();
    releaseOutside();
    await running?.catch(() => {});
    await api.close();
    await store.close();
  }
});

test('mapped teardown scopes wait only for their own index', { timeout: 15_000 }, async () => {
  let release, running;
  const gate = new Promise((resolve) => { release = resolve; });
  const events = [];
  try {
    const group = mappedTaskGroup('group', { value: [0, 1] }, ({ value }) => {
      const setup = task('setup', ({ mapIndex }) => mapIndex).asSetup();
      const fast = task('fast', () => 'done').dependsOn(setup);
      const inside = task('inside', async ({ mapIndex }) => {
        if (mapIndex === 1) await gate;
        return 'done';
      }).dependsOn(setup);
      const join = task('join', () => 'joined', { triggerRule: 'one_success' }).dependsOn(fast, inside);
      return task('teardown', ({ mapIndex }) => { events.push(mapIndex); })
        .partial({ value }).dependsOn(join).asTeardown({ setups: setup });
    });
    const dag = new DAG({ dagId: 'mapped_scope', tasks: [group] });
    running = new LocalExecutor({ maxConcurrency: 8 }).run(dag);
    await until(() => events.includes(0));
    assert.deepEqual(events, [0]);
    release();
    assert.equal((await running).dagRun.state, 'success');
    assert.deepEqual(events, [0, 1]);
  } finally {
    release();
    await running?.catch(() => {});
  }
});

test('teardown outside a loop waits for its completed iterations', async () => {
  const store = createSqliteMetadataStore(':memory:');
  try {
    const setup = task('setup', () => 'ready').asSetup();
    const loop = taskGroup('loop', () => {
      const first = task('first', () => 'first');
      return task('last', () => 'last').dependsOn(first);
    }).loop({ maxIterations: 2 }).dependsOn(setup);
    const end = task('end', () => 'done').dependsOn(loop);
    const teardown = task('teardown', () => 'released').dependsOn(end).asTeardown({ setups: setup });
    const dag = new DAG({ dagId: 'loop_scope', tasks: [setup, loop, end, teardown] });
    const result = await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    assert.equal(result.dagRun.state, 'success');
    assert.equal(result.taskInstances.find((item) => item.taskId === 'teardown')?.result, 'released');
    assert.equal(result.taskInstances.filter((item) => item.taskId === 'loop.first' && item.state === 'success').length, 2);
  } finally {
    await store.close();
  }
});

test('a run cannot succeed while a task has never been scheduled', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const setup = task('setup', () => 'ready').asSetup();
  const teardown = task('teardown', () => 'released').asTeardown({ setups: setup });
  const missing = task('missing', () => 'done');
  const dag = new DAG({ dagId: 'unscheduled', tasks: [setup, teardown] });
  Object.defineProperty(dag, 'getTeardownScopeTasks', { value: (id) => id === 'teardown' ? [missing] : [] });
  try {
    await assert.rejects(new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' }),
      /could not schedule tasks: teardown/);
    assert.equal((await store.getDagRun('unscheduled', 'run')).state, 'failed');
  } finally {
    await store.close();
  }
});
