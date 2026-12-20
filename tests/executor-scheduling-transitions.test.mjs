import assert from 'node:assert/strict';
import { setTimeout as delay } from 'node:timers/promises';
import test from 'node:test';
import { createSqliteMetadataStore, DAG, LocalExecutor, sensor, task } from '../dist/index.js';
import { DagRunPausedError } from '../dist/dag-run-lease.js';

async function until(predicate) {
  for (let attempt = 0; attempt < 500; attempt++) {
    if (await predicate()) return;
    await delay(10);
  }
  throw new Error('The expected scheduling state was not reached.');
}

for (const waitingKind of ['task', 'sensor']) {
  test(`pausing a claimed run preserves a waiting ${waitingKind} for resumption`, { timeout: 20_000 }, async () => {
    const store = createSqliteMetadataStore(':memory:');
    let release, start;
    const gate = new Promise((resolve) => { release = resolve; });
    const started = new Promise((resolve) => { start = resolve; });
    let waitingCalls = 0;
    const waiting = waitingKind === 'sensor'
      ? sensor('waiting', () => { waitingCalls++; return true; }, { pool: 'blocked' })
      : task('waiting', () => { waitingCalls++; }, { pool: 'blocked' });
    const dag = new DAG({ dagId: 'pause_' + waitingKind, isPausedUponCreation: false, maxActiveTasks: 1,
      tasks: [task('first', async () => { start(); await gate; return 'done'; }, { priorityWeight: 100 }), waiting] });
    const executor = new LocalExecutor({ metadataStore: store });
    let running;
    let lease;
    try {
      await store.tryCreatePool({ poolName: 'blocked', slots: 0, description: null, includeDeferred: false });
      await store.saveDagDefinition(dag.toDefinition());
      const queuedAt = new Date();
      const queued = { dagId: dag.dagId, runId: 'run', runType: 'scheduled', state: 'queued', queuedAt,
        logicalDate: null, partitionKey: null, partitionDate: null, dataIntervalStart: null, dataIntervalEnd: null,
        runAfter: queuedAt, startDate: null, endDate: null };
      await store.createDagRun(queued, { type: 'dag_run_state', dagId: dag.dagId, runId: 'run', state: 'queued', timestamp: queuedAt }, {});
      lease = await store.claimDagRunExecutionLease(dag.dagId, 'run', 'queued');
      assert.ok(lease);
      const now = new Date();
      assert.equal(await store.claimQueuedDagRun(dag.dagId, 'run', now, dag.maxActiveRuns, undefined, lease), true);
      const record = await store.getDagRunRecord(dag.dagId, 'run');
      running = executor.runClaimed(dag, record, now, lease);
      const outcome = running.then((result) => ({ result }), (error) => ({ error }));
      await started;
      await until(async () => ['none', 'scheduled', 'queued'].includes(
        (await store.getTaskInstance(dag.dagId, 'run', 'waiting'))?.state));
      await store.setDagSchedulingState(dag.dagId, 'paused');
      await delay(1200);
      release();
      const actual = await outcome;
      assert.ok(actual.error instanceof DagRunPausedError);
      assert.equal(waitingCalls, 0);
      assert.equal((await store.getTaskInstance(dag.dagId, 'run', 'first')).state, 'success');
      assert.notEqual((await store.getTaskInstance(dag.dagId, 'run', 'waiting')).state, 'failed');
      await store.setDagSchedulingState(dag.dagId, 'active');
      await store.updatePool('blocked', { slots: 1 });
      const resumed = await executor.resumePersisted(dag, await store.getDagRunRecord(dag.dagId, 'run'), [], lease);
      assert.equal(resumed.dagRun.state, 'success');
      assert.equal(waitingCalls, 1);
    } finally {
      release();
      await running?.catch(() => {});
      if (lease) await store.releaseDagRunExecutionLease(dag.dagId, 'run', lease);
      await store.close();
    }
  });
}

test('pausing a rescheduled sensor preserves its attempt for resumption', { timeout: 20_000 }, async () => {
  const store = createSqliteMetadataStore(':memory:');
  let pokes = 0, lease, running;
  const dag = new DAG({ dagId: 'pause_rescheduled', isPausedUponCreation: false,
    tasks: [sensor('wait', () => ++pokes > 1, { mode: 'reschedule', pokeIntervalMs: 60_000, timeoutMs: 120_000 })] });
  const executor = new LocalExecutor({ metadataStore: store });
  try {
    await store.saveDagDefinition(dag.toDefinition());
    const queuedAt = new Date();
    await store.createDagRun({ dagId: dag.dagId, runId: 'run', runType: 'scheduled', state: 'queued', queuedAt,
      logicalDate: null, partitionKey: null, partitionDate: null, dataIntervalStart: null, dataIntervalEnd: null,
      runAfter: queuedAt, startDate: null, endDate: null },
    { type: 'dag_run_state', dagId: dag.dagId, runId: 'run', state: 'queued', timestamp: queuedAt }, {});
    lease = await store.claimDagRunExecutionLease(dag.dagId, 'run', 'queued');
    assert.ok(lease);
    const now = new Date();
    assert.equal(await store.claimQueuedDagRun(dag.dagId, 'run', now, dag.maxActiveRuns, undefined, lease), true);
    running = executor.runClaimed(dag, await store.getDagRunRecord(dag.dagId, 'run'), now, lease);
    const outcome = running.then((result) => ({ result }), (error) => ({ error }));
    await until(async () => (await store.getTaskInstance(dag.dagId, 'run', 'wait'))?.state === 'up_for_reschedule');
    await store.setDagSchedulingState(dag.dagId, 'paused');
    assert.ok((await outcome).error instanceof DagRunPausedError);
    assert.equal(pokes, 1);
    await store.setDagSchedulingState(dag.dagId, 'active');
    await store.db.updateTable('task_instances').set({ next_run_at: new Date(0).toISOString() })
      .where('dag_id', '=', dag.dagId).where('run_id', '=', 'run').execute();
    const result = await executor.resumePersisted(dag, await store.getDagRunRecord(dag.dagId, 'run'), [], lease);
    assert.equal(result.dagRun.state, 'success');
    assert.equal(result.taskInstances[0].tryNumber, 1);
    assert.equal(pokes, 2);
  } finally {
    if (running) executor.cancelDagRun(dag.dagId, 'run');
    await running?.catch(() => {});
    if (lease) await store.releaseDagRunExecutionLease(dag.dagId, 'run', lease);
    await store.close();
  }
});

test('a definition refresh releases waiting work and resumes with the updated task', { timeout: 20_000 }, async () => {
  const store = createSqliteMetadataStore(':memory:');
  const executor = new LocalExecutor({ metadataStore: store });
  let start, release, running, lease;
  const started = new Promise((resolve) => { start = resolve; });
  const gate = new Promise((resolve) => { release = resolve; });
  const calls = [];
  const makeDag = (version) => new DAG({ dagId: 'refresh_waiting', description: version,
    disableBundleVersioning: true, isPausedUponCreation: false, maxActiveTasks: 1, tasks: [
      task('first', async () => { calls.push('first'); start(); await gate; }, { priorityWeight: 100 }),
      task('waiting', () => { calls.push(version); }, { pool: 'blocked' }),
    ] });
  const original = makeDag('old');
  const updated = makeDag('new');
  try {
    await store.tryCreatePool({ poolName: 'blocked', slots: 0, description: null, includeDeferred: false });
    await store.saveDagDefinition(original.toDefinition());
    const now = new Date();
    await store.createDagRun({ dagId: original.dagId, runId: 'run', runType: 'scheduled', state: 'queued',
      queuedAt: now, logicalDate: null, partitionKey: null, partitionDate: null, dataIntervalStart: null,
      dataIntervalEnd: null, runAfter: now, startDate: null, endDate: null },
    { type: 'dag_run_state', dagId: original.dagId, runId: 'run', state: 'queued', timestamp: now }, {});
    lease = await store.claimDagRunExecutionLease(original.dagId, 'run', 'queued');
    assert.ok(lease);
    assert.equal(await store.claimQueuedDagRun(original.dagId, 'run', now, original.maxActiveRuns, undefined, lease), true);
    running = executor.runClaimed(original, await store.getDagRunRecord(original.dagId, 'run'), now, lease);
    const outcome = running.then((result) => ({ result }), (error) => ({ error }));
    await started;
    await until(async () => ['none', 'scheduled', 'queued'].includes(
      (await store.getTaskInstance(original.dagId, 'run', 'waiting'))?.state));
    await store.saveDagDefinition(updated.toDefinition());
    await store.refreshUnversionedDagRunVersions();
    await delay(1200);
    release();
    const result = await outcome;
    if (result.error) throw result.error;
    assert.equal(result.result.dagRun.state, 'queued');
    assert.deepEqual(calls, ['first']);
    await store.releaseDagRunExecutionLease(original.dagId, 'run', lease);
    lease = undefined;
    await store.updatePool('blocked', { slots: 1 });
    const resumed = await executor.runPersisted(updated, await store.getDagRunRecord(original.dagId, 'run'));
    assert.equal(resumed.dagRun.state, 'success');
    assert.deepEqual(calls, ['first', 'new']);
  } finally {
    release();
    if (running) executor.cancelDagRun(original.dagId, 'run');
    await running?.catch(() => {});
    if (lease) await store.releaseDagRunExecutionLease(original.dagId, 'run', lease);
    await store.close();
  }
});
