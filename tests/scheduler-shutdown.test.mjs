import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import {
  AirflowApiServer, createPostgresMetadataStore, createSqliteMetadataStore, DAG, SchedulerService, task, timeTrigger,
} from '../dist/index.js';
import { setTimeout as delay } from 'node:timers/promises';

for (const dialect of ['sqlite', 'postgres']) {
  test(`${dialect} shutdown grace period fences and recovers an interrupted run`, {
    skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL,
    timeout: 30_000,
  }, async () => {
    const directory = await mkdtemp(join(tmpdir(), 'airflow-shutdown-'));
    const store = dialect === 'sqlite'
      ? createSqliteMetadataStore(join(directory, 'metadata.db'))
      : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
    const dagId = 'shutdown_' + randomUUID();
    let start;
    const started = new Promise((resolve) => { start = resolve; });
    let release;
    const gate = new Promise((resolve) => { release = resolve; });
    let attempts = 0;
    const dag = new DAG({ dagId, tasks: [task('work', async () => {
      if (++attempts === 1) {
        start();
        await gate;
        return 'stale';
      }
      return 'recovered';
    }, { retries: 1, retryDelayMs: 0 })] });
    const scheduler = new SchedulerService({ dags: [dag], metadataStore: store, shutdownGracePeriodMs: 20 });
    const replacement = new SchedulerService({ dags: [dag], metadataStore: store });
    const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
    try {
      await scheduler.runOnce();
      const response = await api.app.inject({
        method: 'POST', url: `/api/v2/dags/${dagId}/dagRuns`,
        headers: { authorization: 'Bearer test' }, payload: { dag_run_id: 'run', logical_date: null, conf: {} },
      });
      assert.equal(response.statusCode, 200, response.body);
      await scheduler.runOnce();
      await started;
      const lease = await store.db.selectFrom('dag_run_execution_leases').select('token')
        .where('dag_id', '=', dagId).where('run_id', '=', 'run').executeTakeFirstOrThrow();
      const queue = 'queue_' + randomUUID();
      const workload = {
        workloadId: randomUUID(), dagId, runId: 'run', taskId: 'work', mapIndex: -1, tryNumber: 1,
        queue, bundleName: 'bundle', bundleVersion: 'a'.repeat(64), payload: 'payload', executionLease: lease.token,
      };
      await store.enqueueTaskWorkload(workload);
      const now = new Date();
      await store.claimNextTaskWorkload('worker', queue, now, new Date(now.getTime() + 60_000));
      const queuedId = randomUUID();
      await store.enqueueTaskWorkload({ ...workload, workloadId: queuedId });
      await scheduler.stop();
      assert.equal((await store.getDagRun(dagId, 'run')).state, 'running');
      assert.equal((await store.listTaskInstances(dagId, 'run'))[0].state, 'running');
      assert.equal((await store.getTaskWorkload(workload.workloadId)).state, 'cancelling');
      assert.equal((await store.getTaskWorkload(queuedId)).state, 'cancelled');
      assert.equal(await store.finishTaskWorkload(workload.workloadId, 'worker', 'cancelled', ''), true);
      await assert.rejects(store.enqueueTaskWorkload({ ...workload, workloadId: randomUUID() }), /lease has expired/);
      await replacement.runOnce();
      await replacement.stop();
      const [instance] = await store.listTaskInstances(dagId, 'run');
      assert.equal(instance.state, 'success');
      assert.equal(instance.tryNumber, 2);
      assert.equal(instance.result, 'recovered');
      release();
      await new Promise((resolve) => setImmediate(resolve));
      assert.equal((await store.listTaskInstances(dagId, 'run'))[0].result, 'recovered');
    } finally {
      release();
      await Promise.all([scheduler.stop(), replacement.stop()]);
      await api.close();
      try { await store.deleteDagDefinition(dagId); } finally {
        await store.close();
        await rm(directory, { recursive: true, force: true });
      }
    }
  });
}

test('shutdown drains active runs by default', { timeout: 15_000 }, async () => {
  const store = createSqliteMetadataStore(':memory:');
  let start;
  const started = new Promise((resolve) => { start = resolve; });
  let release;
  const gate = new Promise((resolve) => { release = resolve; });
  const dag = new DAG({ dagId: 'drain', tasks: [task('work', async () => { start(); await gate; return 'done'; })] });
  const scheduler = new SchedulerService({ dags: [dag], metadataStore: store });
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
  try {
    await scheduler.runOnce();
    const response = await api.app.inject({
      method: 'POST', url: '/api/v2/dags/drain/dagRuns',
      headers: { authorization: 'Bearer test' }, payload: { dag_run_id: 'run', logical_date: null, conf: {} },
    });
    assert.equal(response.statusCode, 200, response.body);
    await scheduler.runOnce();
    await started;
    let stopped = false;
    const stopping = scheduler.stop().then(() => { stopped = true; });
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal(stopped, false);
    release();
    await stopping;
    assert.equal((await store.getDagRun('drain', 'run')).state, 'success');
  } finally {
    release();
    await scheduler.stop();
    await api.close();
    await store.close();
  }
});

test('shutdown reports a lease interruption failure and still stops the active run', {
  timeout: 15_000,
}, async () => {
  const store = createSqliteMetadataStore(':memory:');
  let start;
  const started = new Promise((resolve) => { start = resolve; });
  let release;
  const gate = new Promise((resolve) => { release = resolve; });
  const dag = new DAG({ dagId: 'shutdown_error', isPausedUponCreation: false,
    tasks: [task('work', async () => { start(); await gate; })] });
  const errors = [];
  const scheduler = new SchedulerService({ dags: [dag], metadataStore: store, shutdownGracePeriodMs: 0,
    onError: (error, dagId, runId) => errors.push([error.message, dagId, runId]) });
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
  const interrupt = store.interruptDagRunExecutionLease.bind(store);
  try {
    await scheduler.runOnce();
    const response = await api.app.inject({ method: 'POST', url: '/api/v2/dags/shutdown_error/dagRuns',
      headers: { authorization: 'Bearer test' }, payload: { dag_run_id: 'run', logical_date: null, conf: {} } });
    assert.equal(response.statusCode, 200, response.body);
    await scheduler.runOnce();
    await started;
    store.interruptDagRunExecutionLease = async () => { throw new Error('storage unavailable'); };
    await scheduler.stop();
    assert.deepEqual(errors, [['storage unavailable', dag.dagId, 'run']]);
    assert.equal((await store.getDagRun(dag.dagId, 'run')).state, 'running');
  } finally {
    store.interruptDagRunExecutionLease = interrupt;
    release();
    await scheduler.stop();
    await api.close();
    await store.close();
  }
});

test('shutdown wakes sleeping scheduler and triggerer loops', { timeout: 10_000 }, async () => {
  const store = createSqliteMetadataStore(':memory:');
  const dag = new DAG({ dagId: 'wake', tasks: [task('work', () => 1)] });
  const scheduler = new SchedulerService({ dags: [dag], metadataStore: store, pollIntervalMs: 60_000 });
  let ticked;
  const firstTick = new Promise((resolve) => { ticked = resolve; });
  const runOnce = scheduler.runOnce.bind(scheduler);
  scheduler.runOnce = async (...args) => {
    await runOnce(...args);
    ticked();
  };
  try {
    scheduler.start();
    await firstTick;
    await new Promise((resolve) => setImmediate(resolve));
    await scheduler.stop();
    assert.equal(scheduler.triggerer.isRunning, false);
  } finally {
    await scheduler.stop();
    await store.close();
  }
});

test('shutdown grace period validates its range', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const dag = new DAG({ dagId: 'validate', tasks: [task('work', () => 1)] });
  try {
    for (const shutdownGracePeriodMs of [-1, 0.5, Infinity, 2_147_483_648]) {
      assert.throws(() => new SchedulerService({ dags: [dag], metadataStore: store, shutdownGracePeriodMs }), RangeError);
    }
    assert.equal(new SchedulerService({ dags: [dag], metadataStore: store, shutdownGracePeriodMs: 0 }).shutdownGracePeriodMs, 0);
  } finally {
    await store.close();
  }
});

for (const dialect of ['sqlite', 'postgres']) {
  test(`${dialect} recovers a claimed trigger before the resumed task starts`, {
    skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL, timeout: 30_000,
  }, async () => {
    const directory = await mkdtemp(join(tmpdir(), 'airflow-resume-'));
    const store = dialect === 'sqlite'
      ? createSqliteMetadataStore(join(directory, 'metadata.db'))
      : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
    const dagId = 'resume_' + randomUUID();
    const dag = new DAG({ dagId, tasks: [task('wait', (context) => {
      if (context.triggerEvent !== undefined) return 'resumed';
      context.defer(timeTrigger(new Date(0)));
    })] });
    const first = new SchedulerService({ dags: [dag], metadataStore: store });
    const replacement = new SchedulerService({ dags: [dag], metadataStore: store });
    const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
    const until = async (predicate) => {
      for (let attempt = 0; attempt < 500; attempt++) {
        if (await predicate()) return;
        await delay(10);
      }
      throw new Error('Timed out waiting for trigger state.');
    };
    try {
      await first.runOnce();
      const response = await api.app.inject({
        method: 'POST', url: `/api/v2/dags/${dagId}/dagRuns`,
        headers: { authorization: 'Bearer test' }, payload: { dag_run_id: 'run', logical_date: null, conf: {} },
      });
      assert.equal(response.statusCode, 200, response.body);
      await first.runOnce();
      await until(async () => (await store.listTaskInstances(dagId, 'run'))[0]?.state === 'deferred');
      await first.triggerer.runOnce();
      await until(async () => (await store.db.selectFrom('task_triggers').select('state')
        .where('dag_id', '=', dagId).executeTakeFirst())?.state === 'fired');
      await first.stop();
      const lease = await store.claimDagRunExecutionLease(dagId, 'run', 'running');
      assert.ok(lease);
      const now = new Date();
      const owner = randomUUID();
      const [trigger] = await store.claimReadyTaskTriggers(dagId, 'run', owner, now, new Date(+now + 60_000), lease);
      assert.ok(trigger);
      await store.db.updateTable('task_instances').set({ state: 'scheduled' })
        .where('dag_id', '=', dagId).where('run_id', '=', 'run').execute();
      await store.expireDagRunExecutionLease(dagId, 'run', lease);
      await replacement.runOnce();
      await replacement.stop();
      const [instance] = await store.listTaskInstances(dagId, 'run');
      assert.equal(instance.state, 'success');
      assert.equal(instance.result, 'resumed');
      await store.acknowledgeTaskTriggerClaims([trigger.triggerId], owner);
      assert.equal((await store.db.selectFrom('task_triggers').select('state')
        .where('trigger_id', '=', trigger.triggerId).executeTakeFirstOrThrow()).state, 'consumed');
    } finally {
      await Promise.all([first.stop(), replacement.stop()]);
      await api.close();
      try { await store.deleteDagDefinition(dagId); } finally {
        await store.close();
        await rm(directory, { recursive: true, force: true });
      }
    }
  });
}
