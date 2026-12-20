import assert from 'node:assert/strict';
import test from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import { randomUUID } from 'node:crypto';
import {
  AirflowApiServer, createPostgresMetadataStore, createSqliteMetadataStore,
  DAG, LocalExecutor, planBackfillRuns, skipTask, task,
} from '../dist/index.js';
import { deserializeDAGDefinition } from '../dist/dag-serialization.js';
import { evaluatePastTaskDependency, getPastTaskDependency } from '../dist/past-dependency.js';

const date = (n) => new Date(`2026-01-${String(n).padStart(2, '0')}T00:00:00Z`);
const runOptions = (n, runType = 'scheduled') => ({ runId: `run-${n}`, runType, logicalDate: date(n) });
const deferred = () => {
  let resolve;
  const promise = new Promise((done) => { resolve = done; });
  return { promise, resolve };
};
async function until(check) {
  const deadline = Date.now() + 5000;
  while (!(await check())) {
    if (Date.now() > deadline) throw new Error('Condition did not become true.');
    await delay(15);
  }
}

test('past dependencies validate, clone and serialize', () => {
  for (const key of ['dependsOnPast', 'waitForDownstream', 'ignoreFirstDependsOnPast']) {
    assert.throws(() => task('bad', () => 1, { [key]: 1 }), TypeError);
  }
  const mapped = task('work', () => 1, { waitForDownstream: true, ignoreFirstDependsOnPast: true })
    .expand({ value: [1, 2] });
  assert.equal(mapped.dependsOnPast, true);
  const definition = new DAG({ dagId: 'past', tasks: [mapped] }).toDefinition();
  const restored = deserializeDAGDefinition(definition).toDefinition().tasks[0];
  assert.equal(restored.dependsOnPast, true);
  assert.equal(restored.waitForDownstream, true);
  assert.equal(restored.ignoreFirstDependsOnPast, true);
});

test('past dependency checks all mapped instances and direct downstream tasks', () => {
  const options = { taskId: 'work', dependsOnPast: true, waitForDownstream: true };
  const states = (work, downstream) => new Map([
    ['work', work.map((state) => ({ state }))],
    ['next', downstream.map((state) => ({ state }))],
  ]);
  assert.equal(evaluatePastTaskDependency(options, ['next'], null, false), null);
  assert.match(evaluatePastTaskDependency(options, ['next'], states(['success', 'failed'], []), true), /Previous/);
  assert.match(evaluatePastTaskDependency(options, ['next'], states(['success', 'skipped'], ['running']), true), /Downstream/);
  assert.equal(evaluatePastTaskDependency(options, ['next'], states(['success', 'skipped'], ['skipped']), true), null);
  assert.match(evaluatePastTaskDependency(options, [], states([], []), false), /not run/);
  assert.equal(evaluatePastTaskDependency({ ...options, ignoreFirstDependsOnPast: true }, [], states([], []), false), null);
  assert.match(evaluatePastTaskDependency({ ...options, ignoreFirstDependsOnPast: true }, [], states([], []), true), /not run/);
  assert.equal(evaluatePastTaskDependency(options, [], states([], []), true, true), null);
});

for (const persisted of [false, true]) {
  test(`waitForDownstream releases after the previous run finishes downstream (${persisted ? 'stored' : 'local'})`, async () => {
    const store = persisted ? createSqliteMetadataStore(':memory:') : null;
    const executor = new LocalExecutor(store ? { metadataStore: store } : {});
    const entered = deferred();
    const release = deferred();
    const calls = [];
    const work = task('work', ({ dagRun }) => { calls.push(dagRun.runId); }, { waitForDownstream: true });
    const downstream = task('downstream', async ({ dagRun }) => {
      if (dagRun.runId === 'run-1') { entered.resolve(); await release.promise; }
    }).dependsOn(work);
    const dag = new DAG({ dagId: 'past_wait', tasks: [work, downstream] });
    let first;
    let second;
    try {
      first = executor.run(dag, runOptions(1));
      await entered.promise;
      second = executor.run(dag, runOptions(2));
      if (store) await until(async () => (await store.getTaskInstance('past_wait', 'run-2', 'work', -1))?.state === 'scheduled');
      else await delay(50);
      assert.deepEqual(calls, ['run-1']);
      release.resolve();
      assert.equal((await first).dagRun.state, 'success');
      assert.equal((await second).dagRun.state, 'success');
      assert.deepEqual(calls, ['run-1', 'run-2']);
    } finally {
      release.resolve();
      await Promise.allSettled([first, second]);
      await store?.close();
    }
  });

  test(`ignoreFirst waits for a previous task that has yet to be created (${persisted ? 'stored' : 'local'})`, async () => {
    const store = persisted ? createSqliteMetadataStore(':memory:') : null;
    const executor = new LocalExecutor(store ? { metadataStore: store } : {});
    const entered = deferred();
    const release = deferred();
    const calls = [];
    const prepare = task('prepare', async ({ dagRun }) => {
      if (dagRun.runId === 'run-1') { entered.resolve(); await release.promise; }
    });
    const work = task('work', ({ dagRun }) => { calls.push(dagRun.runId); }, {
      dependsOnPast: true, ignoreFirstDependsOnPast: true,
    }).dependsOn(prepare);
    const dag = new DAG({ dagId: 'past_creation', tasks: [prepare, work] });
    let first;
    let second;
    try {
      first = executor.run(dag, runOptions(1));
      await entered.promise;
      second = executor.run(dag, runOptions(2));
      if (store) await until(async () => (await store.getTaskInstance('past_creation', 'run-2', 'work', -1))?.state === 'scheduled');
      else await delay(50);
      assert.deepEqual(calls, []);
      release.resolve();
      assert.equal((await first).dagRun.state, 'success');
      assert.equal((await second).dagRun.state, 'success');
      assert.deepEqual(calls, ['run-1', 'run-2']);
    } finally {
      release.resolve();
      await Promise.allSettled([first, second]);
      await store?.close();
    }
  });
}

test('catchup selects non-manual runs and skipped instances satisfy the dependency', async () => {
  const store = createSqliteMetadataStore(':memory:');
  try {
    const work = task('work', ({ dagRun }) => {
      if (dagRun.runId === 'run-1') skipTask();
      if (dagRun.runId === 'run-2') throw new Error('manual failure');
      return 'done';
    }, { dependsOnPast: true });
    const dag = new DAG({ dagId: 'past_catchup', catchup: true, tasks: [work] });
    const executor = new LocalExecutor({ metadataStore: store });
    await executor.run(dag, runOptions(1));
    await executor.run(dag, runOptions(2, 'manual'));
    assert.equal((await executor.run(dag, runOptions(3))).taskInstances[0].result, 'done');
  } finally { await store.close(); }
});

for (const dialect of ['sqlite', 'postgres']) {
  test(`${dialect} reads only relevant previous task states across maps and regions`, {
    skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL,
  }, async () => {
    const store = dialect === 'sqlite' ? createSqliteMetadataStore(':memory:')
      : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
    const dagId = `past_states_${randomUUID()}`;
    const work = task('work_1', () => 1, { dependsOnPast: true }).expand({ value: [1, 2] });
    const other = task('workX1', () => 2);
    const upper = task('WORK_1', () => 3);
    const dag = new DAG({ dagId, tasks: [work, other, upper] });
    try {
      await new LocalExecutor({ metadataStore: store }).run(dag, runOptions(1));
      const original = await store.getTaskInstance(dagId, 'run-1', 'work_1', 0);
      await store.saveTaskInstance({ ...original, regionId: 'loop', regionIndex: 1, state: 'failed' });
      const unrelated = await store.getTaskInstance(dagId, 'run-1', 'WORK_1', -1);
      await store.saveTaskInstance({ ...unrelated, regionId: 'loop', regionIndex: 1, state: 'upstream_failed' });
      const ids = ['work_1', ...Array.from({ length: 110 }, (_, index) => `missing_${index}`)];
      const states = await store.listTaskInstanceStatesForTasks(dagId, 'run-1', ids);
      assert.deepEqual(states.map(({ taskId, state }) => `${taskId}:${state}`).sort(), ['work_1:failed', 'work_1:success']);
      store.listTaskInstances = () => { throw new Error('Full run read is unexpected.'); };
      const reason = await getPastTaskDependency(store,
        { dagId, runId: 'run-2', logicalDate: date(2), runType: 'scheduled' }, false, dag.toDefinition().tasks[0], []);
      assert.match(reason, /Previous task instances/);
      const downstreamReason = await getPastTaskDependency(store,
        { dagId, runId: 'run-2', logicalDate: date(2), runType: 'scheduled' }, false,
        { ...dag.toDefinition().tasks[1], waitForDownstream: true }, ['work_1']);
      assert.match(downstreamReason, /Downstream/);
    } finally {
      try { await store.deleteDagDefinition(dagId); } finally { await store.close(); }
    }
  });
}

test('new tasks can start with ignoreFirst and retain their earlier history', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const executor = new LocalExecutor({ metadataStore: store });
  const old = new DAG({ dagId: 'past_added', tasks: [task('old', () => 1)] });
  const added = new DAG({ dagId: 'past_added', tasks: [task('work', () => 2, {
    dependsOnPast: true, ignoreFirstDependsOnPast: true,
  })] });
  try {
    await executor.run(old, runOptions(1));
    const options = added.toDefinition().tasks[0];
    const run2 = { dagId: 'past_added', runId: 'run-2', logicalDate: date(2), runType: 'scheduled' };
    assert.equal(await getPastTaskDependency(store, run2, false, options, []), null);
    assert.match(await getPastTaskDependency(store, run2, false, { ...options, ignoreFirstDependsOnPast: false }, []), /not run/);
    assert.equal((await executor.run(added, runOptions(2))).taskInstances[0].result, 2);
    const instance = await store.getTaskInstance('past_added', 'run-2', 'work', -1);
    await store.saveTaskInstance({ ...instance, taskId: 'region_work', regionId: 'loop', regionIndex: 1 });
    await executor.run(old, runOptions(3));
    assert.match(await getPastTaskDependency(store,
      { ...run2, runId: 'run-4', logicalDate: date(4) }, false, { ...options, taskId: 'region_work' }, []), /not run/);
  } finally { await store.close(); }
});

test('the first backfill run can start before earlier logical dates', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const dag = new DAG({ dagId: 'past_backfill', startDate: date(1), schedule: '@daily', catchup: true,
    tasks: [task('work', () => 42, { dependsOnPast: true })] });
  try {
    await store.saveDagDefinition(dag.toDefinition());
    const runs = planBackfillRuns(dag.toDefinition(), date(1), date(3), false, date(10), 'failed');
    const backfill = await store.createBackfill({ dagId: dag.dagId, fromDate: date(1), toDate: date(3),
      reprocessBehavior: 'failed' }, runs);
    const slots = (await store.listBackfillDagRunRecords(backfill.id)).items;
    const first = await store.getDagRunRecord(dag.dagId, slots[0].dagRunId);
    assert.equal(await store.isFirstBackfillRun(dag.dagId, first.dagRun.runId), true);
    assert.equal((await new LocalExecutor({ metadataStore: store }).runPersisted(dag, first)).taskInstances[0].result, 42);
  } finally { await store.close(); }
});

test('failed previous instances block scheduling and appear in API dependencies', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const executor = new LocalExecutor({ metadataStore: store });
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test-token', logger: false });
  const work = task('work', () => { throw new Error('failed'); }, { dependsOnPast: true });
  const dag = new DAG({ dagId: 'past_api', tasks: [work] });
  let second;
  try {
    await executor.run(dag, runOptions(1));
    second = executor.run(dag, runOptions(2));
    const settled = second.catch((error) => error);
    await until(async () => (await store.getTaskInstance('past_api', 'run-2', 'work', -1))?.state === 'scheduled');
    const response = await api.app.inject({ method: 'GET',
      url: '/api/v2/dags/past_api/dagRuns/run-2/taskInstances/work/dependencies',
      headers: { authorization: 'Bearer test-token' } });
    assert.equal(response.statusCode, 200, response.body);
    assert.ok(response.json().dependencies.some((dep) => dep.name === 'Previous Dagrun State'));
    const definition = await api.app.inject({ method: 'GET', url: '/api/v2/dags/past_api/tasks/work',
      headers: { authorization: 'Bearer test-token' } });
    assert.equal(definition.json().depends_on_past, true);
    executor.cancelDagRun('past_api', 'run-2');
    assert.ok((await settled) instanceof Error);
  } finally {
    executor.cancelDagRun('past_api', 'run-2');
    if (second) await second.catch(() => {});
    await api.close();
    await store.close();
  }
});

test('a DAG timeout skips a task waiting for its previous run', { timeout: 15_000 }, async () => {
  const calls = [];
  const work = task('work', ({ dagRun }) => {
    calls.push(dagRun.runId);
    throw new Error('Previous run failed');
  }, { dependsOnPast: true });
  const dag = new DAG({ dagId: 'past_timeout', dagRunTimeoutMs: 500, tasks: [work] });
  const executor = new LocalExecutor();
  assert.equal((await executor.run(dag, runOptions(1))).dagRun.state, 'failed');
  const result = await executor.run(dag, runOptions(2));
  assert.equal(result.dagRun.state, 'failed');
  assert.equal(result.taskInstances[0].state, 'skipped');
  assert.equal(result.taskInstances[0].durationMs, 0);
  assert.deepEqual(calls, ['run-1']);
});

test('PostgreSQL checks previous task states', { skip: !process.env.AIRFLOW_TEST_POSTGRES_URL }, async () => {
  const store = createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
  const dagId = `past_${randomUUID()}`;
  try {
    const dag = new DAG({ dagId, tasks: [task('work', () => 42, { dependsOnPast: true })] });
    const executor = new LocalExecutor({ metadataStore: store });
    await executor.run(dag, runOptions(1));
    assert.equal((await executor.run(dag, runOptions(2))).taskInstances[0].result, 42);
  } finally {
    try { await store.deleteDagDefinition(dagId); } finally { await store.close(); }
  }
});

for (const persisted of [false, true]) {
  test(`a later task start date excludes earlier failures (${persisted ? 'stored' : 'local'})`, async () => {
    const store = persisted ? createSqliteMetadataStore(':memory:') : null;
    const executor = new LocalExecutor(store ? { metadataStore: store } : {});
    const earlier = new DAG({ dagId: 'past_start_date', catchup: true, tasks: [
      task('work', () => { throw new Error('Earlier failure'); }, { dependsOnPast: true }),
    ] });
    const later = new DAG({ dagId: 'past_start_date', catchup: true, tasks: [
      task('work', () => 'done', { dependsOnPast: true, startDate: date(2) }),
    ] });
    try {
      assert.equal((await executor.run(earlier, runOptions(1))).dagRun.state, 'failed');
      const result = await executor.run(later, runOptions(2));
      assert.equal(result.dagRun.state, 'success');
      assert.equal(result.taskInstances[0].result, 'done');
    } finally { await store?.close(); }
  });
}
