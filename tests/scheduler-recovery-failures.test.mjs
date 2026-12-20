import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { setTimeout as delay } from 'node:timers/promises';
import test from 'node:test';
import { asset, createSqliteMetadataStore, DAG, LocalExecutor, SchedulerService, sensor, task, timeTrigger } from '../dist/index.js';
import { DagRunLeaseLostError, DagRunPausedError } from '../dist/dag-run-lease.js';

async function until(check) {
  const deadline = Date.now() + 15_000;
  while (Date.now() < deadline) {
    if (await check()) return;
    await delay(10);
  }
  throw new Error('Recovery did not reach the expected state.');
}

test('a paused run releases its lease and resumes when scheduling is active', { timeout: 30_000 }, async () => {
  const store = createSqliteMetadataStore(':memory:');
  let executions = 0, paused = false;
  const errors = [];
  const dag = new DAG({ dagId: 'pause_recovery', isPausedUponCreation: false,
    tasks: [task('work', () => ++executions)] });
  const scheduler = new SchedulerService({ dags: [dag], metadataStore: store,
    onError: (error) => errors.push(error.message) });
  const recordState = store.recordTaskInstanceState;
  store.recordTaskInstanceState = async function (...args) {
    if (!paused && args[1].state === 'queued') {
      paused = true;
      await store.setDagSchedulingState(dag.dagId, 'paused');
      throw new DagRunPausedError();
    }
    return recordState.apply(this, args);
  };
  try {
    await scheduler.runOnce();
    const now = new Date();
    await store.createDagRun({ dagId: dag.dagId, runId: 'run', runType: 'scheduled', state: 'queued', queuedAt: now,
      logicalDate: null, partitionKey: null, partitionDate: null, dataIntervalStart: null, dataIntervalEnd: null,
      runAfter: now, startDate: null, endDate: null },
    { type: 'dag_run_state', dagId: dag.dagId, runId: 'run', state: 'queued', timestamp: now }, {});
    await scheduler.runOnce();
    await until(async () => {
      const lease = await store.db.selectFrom('dag_run_execution_leases').select('expires_at')
        .where('dag_id', '=', dag.dagId).where('run_id', '=', 'run').executeTakeFirst();
      return paused && lease?.expires_at === new Date(0).toISOString();
    });
    assert.equal((await store.getDagRun(dag.dagId, 'run')).state, 'running');
    assert.equal(executions, 0);
    assert.deepEqual(errors, []);
    await store.setDagSchedulingState(dag.dagId, 'active');
    await until(async () => {
      await scheduler.runOnce();
      return (await store.getDagRun(dag.dagId, 'run')).state === 'success';
    });
    assert.equal(executions, 1);
    assert.deepEqual(errors, []);
  } finally {
    store.recordTaskInstanceState = recordState;
    await scheduler.stop();
    await store.close();
  }
});

test('scheduler retries recovery after workload cancellation or transient metadata failures', { timeout: 90_000 }, async () => {
  for (const scenario of ['workload', 'quiesce_error', 'lease_lost', 'discard_error']) {
    const store = createSqliteMetadataStore(':memory:');
    const errors = [];
    let calls = 0;
    const dag = new DAG({ dagId: 'recovery_' + scenario, isPausedUponCreation: false,
      tasks: [task('work', () => ++calls)] });
    const scheduler = new SchedulerService({ dags: [dag], metadataStore: store, onError: (error) => errors.push(error) });
    const quiesce = store.quiesceDagRunWorkloads;
    const discard = store.discardDagRunTaskSlotClaims;
    try {
      await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
      await store.db.updateTable('dag_runs').set({ state: 'running', end_date: null })
        .where('dag_id', '=', dag.dagId).where('run_id', '=', 'run').execute();
      await store.db.updateTable('task_instances').set({ state: 'queued', end_date: null })
        .where('dag_id', '=', dag.dagId).where('run_id', '=', 'run').execute();
      const oldLease = await store.claimDagRunExecutionLease(dag.dagId, 'run', 'running');
      await store.expireDagRunExecutionLease(dag.dagId, 'run', oldLease);
      const workloadId = randomUUID();
      if (scenario === 'workload') {
        const queue = randomUUID();
        await store.enqueueTaskWorkload({ workloadId, dagId: dag.dagId, runId: 'run', taskId: 'work',
          mapIndex: -1, tryNumber: 1, queue, bundleName: 'bundle', bundleVersion: 'a'.repeat(64), payload: 'payload' });
        const now = new Date();
        await store.claimNextTaskWorkload('worker', queue, now, new Date(+now + 60_000));
      } else if (scenario === 'discard_error') {
        store.discardDagRunTaskSlotClaims = async () => { throw new Error('slot metadata unavailable'); };
      } else {
        store.quiesceDagRunWorkloads = async () => {
          if (scenario === 'lease_lost') throw new DagRunLeaseLostError();
          throw new Error('workload metadata unavailable');
        };
      }
      await scheduler.runOnce();
      await until(async () => {
        const lease = await store.db.selectFrom('dag_run_execution_leases').select('expires_at')
          .where('dag_id', '=', dag.dagId).where('run_id', '=', 'run').executeTakeFirst();
        return lease?.expires_at === new Date(0).toISOString();
      });
      assert.equal(calls, 1);
      assert.equal(errors.length, scenario === 'quiesce_error' || scenario === 'discard_error' ? 1 : 0);
      if (scenario === 'workload') {
        assert.equal((await store.getTaskWorkload(workloadId)).state, 'cancelling');
        assert.equal(await store.finishTaskWorkload(workloadId, 'worker', 'cancelled', ''), true);
      }
      store.quiesceDagRunWorkloads = quiesce;
      store.discardDagRunTaskSlotClaims = discard;
      await scheduler.runOnce();
      await until(async () => (await store.getDagRun(dag.dagId, 'run')).state === 'success');
      assert.equal(calls, 2);
    } finally {
      store.quiesceDagRunWorkloads = quiesce;
      store.discardDagRunTaskSlotClaims = discard;
      await scheduler.stop();
      await store.close();
    }
  }
});

test('expired runs retain their state while versions or trigger claims are unavailable', { timeout: 60_000 }, async () => {
  const store = createSqliteMetadataStore(':memory:');
  const errors = [];
  let executions = 0;
  const dag = new DAG({ dagId: 'recovery_dependencies', isPausedUponCreation: false,
    tasks: [task('work', () => ++executions, { retries: 1, retryDelayMs: 0 })] });
  const scheduler = new SchedulerService({ dags: [dag], metadataStore: store,
    onError: (error) => errors.push(error.message) });
  const readVersion = store.getDagVersionById;
  const claimTriggers = store.claimReadyTaskTriggers;
  try {
    await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    await store.db.updateTable('dag_runs').set({ state: 'running', end_date: null })
      .where('dag_id', '=', dag.dagId).where('run_id', '=', 'run').execute();
    await store.db.updateTable('task_instances').set({ state: 'running', end_date: null })
      .where('dag_id', '=', dag.dagId).where('run_id', '=', 'run').execute();
    const lease = await store.claimDagRunExecutionLease(dag.dagId, 'run', 'running');
    assert.ok(lease);
    await store.expireDagRunExecutionLease(dag.dagId, 'run', lease);

    store.getDagVersionById = async () => null;
    await scheduler.runOnce();
    const versionReports = errors.filter((message) => /unavailable DAG version/.test(message)).length;
    assert.ok(versionReports > 0);
    await scheduler.runOnce();
    assert.equal(errors.filter((message) => /unavailable DAG version/.test(message)).length, versionReports);
    assert.equal((await store.getTaskInstance(dag.dagId, 'run', 'work')).state, 'running');

    store.getDagVersionById = readVersion;
    store.claimReadyTaskTriggers = async () => { throw new Error('trigger claims unavailable'); };
    await scheduler.runOnce();
    await until(async () => errors.includes('trigger claims unavailable'));
    await until(async () => {
      const lease = await store.db.selectFrom('dag_run_execution_leases').select('expires_at')
        .where('dag_id', '=', dag.dagId).where('run_id', '=', 'run').executeTakeFirst();
      return lease?.expires_at === new Date(0).toISOString();
    });
    assert.equal((await store.getTaskInstance(dag.dagId, 'run', 'work')).state, 'up_for_retry');

    const reportsBeforeLeaseLoss = errors.length;
    let lostClaims = 0;
    store.claimReadyTaskTriggers = async () => { lostClaims++; throw new DagRunLeaseLostError(); };
    await until(async () => {
      await scheduler.runOnce();
      return lostClaims > 0;
    });
    await until(async () => {
      const lease = await store.db.selectFrom('dag_run_execution_leases').select('expires_at')
        .where('dag_id', '=', dag.dagId).where('run_id', '=', 'run').executeTakeFirst();
      return lease?.expires_at === new Date(0).toISOString();
    });
    assert.equal(errors.length, reportsBeforeLeaseLoss);
    assert.equal((await store.getTaskInstance(dag.dagId, 'run', 'work')).state, 'up_for_retry');

    store.claimReadyTaskTriggers = claimTriggers;
    await until(async () => {
      await scheduler.runOnce();
      return (await store.getDagRun(dag.dagId, 'run')).state === 'success';
    });
    assert.equal(executions, 2);
    assert.equal(errors.filter((message) => message === 'trigger claims unavailable').length, 1);
  } finally {
    store.getDagVersionById = readVersion;
    store.claimReadyTaskTriggers = claimTriggers;
    await scheduler.stop();
    await store.close();
  }
});

test('deferred runs avoid repeated version errors and resume when it returns', { timeout: 45_000 }, async () => {
  const store = createSqliteMetadataStore(':memory:');
  const errors = [];
  let calls = 0;
  const dag = new DAG({ dagId: 'deferred_version', isPausedUponCreation: false, tasks: [
    sensor('wait', ({ triggerEvent, defer }) => {
      if (triggerEvent === undefined) defer(timeTrigger(new Date(0)));
      calls++;
      return true;
    }),
  ] });
  const scheduler = new SchedulerService({ dags: [dag], metadataStore: store,
    onError: (error) => errors.push(error.message) });
  const readVersion = store.getDagVersionById;
  try {
    const first = await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    assert.equal(first.taskInstances[0].state, 'deferred');
    const [trigger] = await store.listTaskTriggersForExecution();
    const now = new Date();
    assert.ok(await store.claimTaskTriggerForExecution(trigger.triggerId, 'test', now, new Date(+now + 60_000)));
    assert.ok(await store.fireTaskTrigger(trigger.triggerId, 'test', { ready: true }));
    store.getDagVersionById = async () => null;
    await scheduler.runOnce();
    const reported = errors.length;
    assert.ok(reported > 0);
    await scheduler.runOnce();
    assert.equal(errors.length, reported);
    assert.ok(errors.every((message) => /unavailable DAG version/.test(message)));
    assert.equal((await store.getTaskInstance(dag.dagId, 'run', 'wait')).state, 'deferred');
    store.getDagVersionById = readVersion;
    await until(async () => {
      await scheduler.runOnce();
      return (await store.getDagRun(dag.dagId, 'run')).state === 'success';
    });
    assert.equal(calls, 1);
    assert.equal(errors.length, reported);
  } finally {
    store.getDagVersionById = readVersion;
    await scheduler.stop();
    await store.close();
  }
});

test('scheduling retries after another scheduler claims a run', { timeout: 30_000 }, async () => {
  const store = createSqliteMetadataStore(':memory:');
  const source = asset('test://scheduler-race');
  const start = new Date('2026-01-01T00:00:00Z');
  const now = new Date('2026-01-02T00:00:00Z');
  const dags = [
    new DAG({ dagId: 'timed_race', schedule: '@daily', startDate: start, catchup: true,
      isPausedUponCreation: false, tasks: [task('work', () => 'timed')] }),
    new DAG({ dagId: 'asset_race', schedule: source, isPausedUponCreation: false,
      tasks: [task('work', () => 'asset')] }),
  ];
  const scheduler = new SchedulerService({ dags, metadataStore: store });
  const methods = ['tryCreateScheduledDagRun', 'tryCreateAssetTriggeredDagRun'];
  const originals = methods.map((method) => store[method]);
  const calls = [0, 0];
  try {
    await scheduler.runOnce(new Date('2025-12-31T00:00:00Z'));
    await store.createAssetEvent({ asset: source, timestamp: now });
    methods.forEach((method, index) => {
      store[method] = async function (...args) {
        calls[index]++;
        if (calls[index] === 1) return false;
        return await originals[index].apply(this, args);
      };
    });
    await scheduler.runOnce(now);
    assert.deepEqual(calls, [1, 1]);
    const scheduledCount = (await store.listDagRuns('timed_race')).length;
    assert.deepEqual(await store.listDagRuns('asset_race'), []);
    await scheduler.runOnce(now);
    await until(async () => (await store.listDagRuns('asset_race')).length === 1);
    assert.ok((await store.listDagRuns('timed_race')).length > scheduledCount);
    assert.ok(calls.every((count) => count > 1));
  } finally {
    methods.forEach((method, index) => { store[method] = originals[index]; });
    await scheduler.stop();
    await store.close();
  }
});
