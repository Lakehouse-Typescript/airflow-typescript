import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { mkdtemp, rm, stat } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import test from 'node:test';
import { Migrator } from 'kysely/migration';
import { metadataMigrationProvider } from '../dist/storage/migrations.js';
import {
  AirflowApiServer, createPostgresMetadataStore, createSqliteMetadataStore,
  DAG, LocalExecutor, RetryDecision, SchedulerService, TaskInstanceLostError, task,
} from '../dist/index.js';

const moduleUrl = new URL('../dist/index.js', import.meta.url).href;

test('interrupted task errors retain their type across worker boundaries', async () => {
  const { serializeTaskWorkerError, hydrateTaskWorkerError } = await import('../dist/executor/task-runner.js');
  const error = hydrateTaskWorkerError(serializeTaskWorkerError(new TaskInstanceLostError()));
  assert.ok(error instanceof TaskInstanceLostError);
});

for (const dialect of ['sqlite', 'postgres']) {
  test(`${dialect} recovers a crashed scheduler and respects retry limits`, {
    skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL,
    timeout: 90_000,
  }, async () => {
    const directory = await mkdtemp(join(tmpdir(), 'airflow-run-lease-'));
    const filename = join(directory, 'metadata.db');
    const dagId = 'lease_' + randomUUID();
    const connect = () => dialect === 'sqlite'
      ? createSqliteMetadataStore(filename)
      : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
    const store = connect();
    const other = connect();
    let child;
    let stderr = '';
    let retries = 0;
    let failures = 0;
    let retryCallbacks = 0;
    let failureCallbacks = 0;
    const retry = task('retry', () => ++retries, { retries: 1, retryDelayMs: 5_000,
      retryPolicy: { evaluate: () => RetryDecision.retry({ delayMs: 0 }) },
      onRetryCallback: () => { retryCallbacks++; } });
    const fail = task('fail', () => ++failures, { retries: 2,
      retryPolicy: { evaluate: (error, attempt, max, context) =>
        error instanceof TaskInstanceLostError && attempt === 1 && max === 3 && context?.taskId === 'fail'
          ? RetryDecision.fail('Stop after loss') : RetryDecision.retry({ delayMs: 0 }) },
      onFailureCallback: () => { failureCallbacks++; } });
    const pause = task('pause', () => 'resumed', { retryPolicy: {
      evaluate: () => RetryDecision.reschedule({ delayMs: 0, maxReschedules: 1 }),
    } });
    const after = task('after', () => 'done').dependsOn(retry);
    const dag = new DAG({ dagId, tasks: [retry, fail, pause, after] });
    const scheduler = new SchedulerService({ dags: [dag], metadataStore: store });
    const second = new SchedulerService({ dags: [dag], metadataStore: other });
    const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
    try {
      await scheduler.runOnce();
      const created = await api.app.inject({
        method: 'POST', url: `/api/v2/dags/${dagId}/dagRuns`,
        headers: { authorization: 'Bearer test' },
        payload: { dag_run_id: 'run', logical_date: null, conf: {} },
      });
      assert.equal(created.statusCode, 200, created.body);
      const source = `
        import { writeFile } from 'node:fs/promises';
        import { createSqliteMetadataStore, createPostgresMetadataStore, DAG, RetryDecision, SchedulerService, task } from ${JSON.stringify(moduleUrl)};
        const store = process.env.DIALECT === 'sqlite'
          ? createSqliteMetadataStore(process.env.DB_FILE)
          : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
        const work = (name) => async () => {
          await writeFile(process.env.MARKER + '_' + name, 'started');
          await new Promise(() => {});
        };
        const retry = task('retry', work('retry'), { retries: 1, retryDelayMs: 5_000,
          retryPolicy: { evaluate: () => RetryDecision.retry({ delayMs: 0 }) }, onRetryCallback: () => {} });
        const fail = task('fail', work('fail'), { retries: 2,
          retryPolicy: { evaluate: (error, attempt, max, context) =>
            error.name === 'TaskInstanceLostError' && attempt === 1 && max === 3 && context?.taskId === 'fail'
              ? RetryDecision.fail('Stop after loss') : RetryDecision.retry({ delayMs: 0 }) }, onFailureCallback: () => {} });
        const pause = task('pause', work('pause'), { retryPolicy: {
          evaluate: () => RetryDecision.reschedule({ delayMs: 0, maxReschedules: 1 }),
        } });
        const after = task('after', () => 'done').dependsOn(retry);
        const dag = new DAG({ dagId: process.env.DAG_ID, tasks: [retry, fail, pause, after] });
        const scheduler = new SchedulerService({ dags: [dag], metadataStore: store });
        await scheduler.runOnce();
        setInterval(() => {}, 60_000);
      `;
      child = spawn(process.execPath, ['--input-type=module', '-e', source], {
        env: { ...process.env, DIALECT: dialect, DB_FILE: filename, DAG_ID: dagId, MARKER: join(directory, 'started') },
        stdio: ['ignore', 'ignore', 'pipe'],
      });
      child.stderr.on('data', (data) => { stderr += data; });
      for (let i = 0; i < 1200; i++) {
        const ready = await Promise.all(['retry', 'fail', 'pause'].map((name) =>
          stat(join(directory, 'started_' + name)).then(() => true, () => false)));
        if (ready.every(Boolean)) break;
        if (child.exitCode !== null || i === 1199) throw new Error('Worker did not start: ' + stderr);
        await delay(50);
      }
      const original = await store.db.selectFrom('dag_run_execution_leases').selectAll()
        .where('dag_id', '=', dagId).where('run_id', '=', 'run').executeTakeFirstOrThrow();
      assert.equal(await other.claimDagRunExecutionLease(dagId, 'run', 'running'), null);
      await second.runOnce();
      assert.equal(retries, 0);
      const exited = new Promise((resolve) => child.once('exit', resolve));
      child.kill('SIGKILL');
      await exited;
      child = undefined;
      await store.db.updateTable('dag_run_execution_leases')
        .set({ expires_at: '2000-01-01T00:00:00.000Z' }).where('dag_id', '=', dagId).execute();
      await Promise.all([scheduler.runOnce(), second.runOnce()]);
      await Promise.all([scheduler.stop(), second.stop()]);
      const instances = await store.listTaskInstances(dagId, 'run');
      assert.equal(instances.find((instance) => instance.taskId === 'retry').state, 'success');
      assert.equal(instances.find((instance) => instance.taskId === 'retry').tryNumber, 2);
      assert.equal(instances.find((instance) => instance.taskId === 'fail').state, 'failed');
      assert.equal(instances.find((instance) => instance.taskId === 'fail').error.name, 'TaskInstanceLostError');
      assert.equal(instances.find((instance) => instance.taskId === 'after').state, 'success');
      assert.equal(instances.find((instance) => instance.taskId === 'pause').state, 'success');
      assert.equal(instances.find((instance) => instance.taskId === 'pause').tryNumber, 1);
      assert.equal((await store.getDagRun(dagId, 'run')).state, 'failed');
      assert.equal(retries, 1);
      assert.equal(failures, 0);
      assert.equal(retryCallbacks, 1);
      assert.equal(failureCallbacks, 1);
      const instance = instances.find((item) => item.taskId === 'retry');
      const event = { type: 'task_instance_state', dagId, runId: 'run', taskId: 'retry',
        state: 'success', tryNumber: 1, timestamp: new Date(), error: null };
      await assert.rejects(store.recordTaskInstanceState(instance, event, [], undefined, original.token), /lease has expired/);
    } finally {
      if (child) child.kill('SIGKILL');
      await Promise.all([scheduler.stop(), second.stop()]);
      await api.close();
      try { await store.deleteDagDefinition(dagId); } finally {
        await other.close();
        await store.close();
        await rm(directory, { recursive: true, force: true });
      }
    }
  });
}

for (const dialect of ['sqlite', 'postgres']) {
  test(`${dialect} recovery waits for remote workloads and fences stale submissions`, {
    skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL,
  }, async () => {
    const directory = await mkdtemp(join(tmpdir(), 'airflow-workload-recovery-'));
    const store = dialect === 'sqlite'
      ? createSqliteMetadataStore(join(directory, 'metadata.db'))
      : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
    const dagId = 'remote_' + randomUUID();
    try {
      const dag = new DAG({ dagId, tasks: [task('work', () => 1)] });
      await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
      await store.db.updateTable('dag_runs').set({ state: 'running', end_date: null })
        .where('dag_id', '=', dagId).execute();
      const oldLease = await store.claimDagRunExecutionLease(dagId, 'run', 'running');
      assert.ok(oldLease);
      const workload = {
        workloadId: randomUUID(), dagId, runId: 'run', taskId: 'work', mapIndex: -1,
        queue: 'queue_' + randomUUID(),
        tryNumber: 1, bundleName: 'bundle', bundleVersion: 'a'.repeat(64),
        payload: 'payload', executionLease: oldLease,
      };
      await store.enqueueTaskWorkload(workload);
      const now = new Date();
      const claimed = await store.claimNextTaskWorkload('worker', workload.queue, now, new Date(now.getTime() + 60_000));
      assert.equal(claimed.workloadId, workload.workloadId);
      const repeated = await store.enqueueTaskWorkload(workload);
      assert.equal(repeated.state, 'running');
      assert.equal(repeated.workerId, 'worker');
      await assert.rejects(store.enqueueTaskWorkload({ ...workload, payload: 'different' }), /conflicts/);
      const queuedId = randomUUID();
      await store.enqueueTaskWorkload({ ...workload, workloadId: queuedId });
      await store.expireDagRunExecutionLease(dagId, 'run', oldLease);
      const lease = await store.claimDagRunExecutionLease(dagId, 'run', 'running', 60_000, true);
      assert.ok(lease);
      await assert.rejects(store.enqueueTaskWorkload({ ...workload, workloadId: randomUUID() }), /lease has expired/);
      assert.equal(await store.quiesceDagRunWorkloads(dagId, 'run', lease), false);
      assert.equal((await store.getTaskWorkload(workload.workloadId)).state, 'cancelling');
      assert.equal((await store.getTaskWorkload(queuedId)).state, 'cancelled');
      assert.equal(await store.finishTaskWorkload(workload.workloadId, 'worker', 'cancelled', ''), true);
      assert.equal(await store.quiesceDagRunWorkloads(dagId, 'run', lease), true);
      await store.releaseDagRunExecutionLease(dagId, 'run', oldLease);
      assert.equal(await store.renewDagRunExecutionLease(dagId, 'run', lease), true);
      await store.releaseDagRunExecutionLease(dagId, 'run', lease);
    } finally {
      try { await store.deleteDagDefinition(dagId); } finally {
        await store.close();
        await rm(directory, { recursive: true, force: true });
      }
    }
  });
}

test('upgrading marks existing running DAG runs for recovery', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airflow-lease-upgrade-'));
  const filename = join(directory, 'metadata.db');
  const dagId = 'legacy_' + randomUUID();
  const original = createSqliteMetadataStore(filename);
  let upgraded;
  try {
    const dag = new DAG({ dagId, tasks: [task('work', () => 1)] });
    await new LocalExecutor({ metadataStore: original }).run(dag, { runId: 'run' });
    await original.db.updateTable('dag_runs').set({ state: 'running', end_date: null })
      .where('dag_id', '=', dagId).execute();
    const migrator = new Migrator({ db: original.db, provider: metadataMigrationProvider });
    const downgraded = await migrator.migrateTo('20261215_0055_task_slot_claims');
    assert.equal(downgraded.error, undefined);
    await original.close();
    upgraded = createSqliteMetadataStore(filename);
    await upgraded.initialize();
    const expired = await upgraded.listExpiredDagRunExecutionLeases(new Date(), 10);
    assert.equal(expired[0]?.dagRun.dagId, dagId);
    assert.ok(await upgraded.claimDagRunExecutionLease(dagId, 'run', 'running', 60_000, true));
  } finally {
    await original.close();
    await upgraded?.close();
    await rm(directory, { recursive: true, force: true });
  }
});
