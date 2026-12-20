import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { setTimeout as delay } from 'node:timers/promises';
import test from 'node:test';
import { createPostgresMetadataStore, createSqliteMetadataStore, DAG, LocalExecutor, task } from '../dist/index.js';
import { createManualDagRun } from '../dist/manual-dag-run-service.js';

for (const dialect of ['sqlite', 'postgres']) {
  test(`${dialect} refreshes unfinished unversioned tasks across definition changes`, {
    skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL,
    timeout: 60_000,
  }, async () => {
    const store = dialect === 'sqlite' ? createSqliteMetadataStore(':memory:')
      : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
    const dagId = 'unversioned_refresh_' + randomUUID();
    const original = () => {
      const source = task('source', () => ['a', 'b']);
      return new DAG({ dagId, disableBundleVersioning: true, tasks: [
        source, task('mapped', (_, args) => args.value).expand({ value: source.output }),
        task('removed', () => 1), task('queued', () => 2), task('running', () => 3), task('finished', () => 4),
      ] });
    };
    const updated = new DAG({ dagId, disableBundleVersioning: true, tasks: [
      task('source', () => ['a', 'b']), task('mapped', () => 'plain'),
      task('queued', () => 2, { queue: 'new_queue' }), task('running', () => 3), task('finished', () => 4),
    ] });
    try {
      const result = await new LocalExecutor({ metadataStore: store }).run(original(), { runId: 'run' });
      await store.clearTaskInstances(result.taskInstances.filter((item) => item.taskId !== 'finished')
        .map((item) => ({ dagId, runId: 'run', taskId: item.taskId, mapIndex: item.mapIndex, maxTries: 1 })));
      for (const [id, state] of [['queued', 'queued'], ['running', 'running']]) {
        const instance = await store.getTaskInstance(dagId, 'run', id);
        await store.saveTaskInstance({ ...instance, state, endDate: null, durationMs: null });
      }
      const runningBefore = await store.getTaskInstance(dagId, 'run', 'running');
      const finishedBefore = await store.getTaskInstance(dagId, 'run', 'finished');
      await store.saveDagDefinition(updated.toDefinition());
      await store.refreshUnversionedDagRunVersions();
      const instances = await store.listTaskInstances(dagId, 'run');
      assert.equal(instances.find((item) => item.taskId === 'removed').state, 'removed');
      assert.deepEqual(instances.filter((item) => item.taskId === 'mapped' && item.mapIndex >= 0)
        .map((item) => item.state), ['removed', 'removed']);
      assert.equal(instances.find((item) => item.taskId === 'mapped' && item.mapIndex === -1).state, 'none');
      const queued = instances.find((item) => item.taskId === 'queued');
      assert.equal(queued.state, 'scheduled');
      assert.equal(queued.queue, 'new_queue');
      assert.equal(instances.find((item) => item.taskId === 'running').dagVersionId, runningBefore.dagVersionId);
      assert.equal(instances.find((item) => item.taskId === 'finished').dagVersionId, finishedBefore.dagVersionId);
      await store.saveDagDefinition(original().toDefinition());
      await store.refreshUnversionedDagRunVersions();
      assert.equal((await store.getTaskInstance(dagId, 'run', 'removed')).state, 'none');
    } finally {
      try { await store.deleteDagDefinition(dagId); } finally { await store.close(); }
    }
  });
}

for (const dialect of ['sqlite', 'postgres']) {
  test(`${dialect} reloads an unversioned run after its active task finishes`, {
    skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL,
    timeout: 60_000,
  }, async () => {
    const store = dialect === 'sqlite' ? createSqliteMetadataStore(':memory:')
      : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
    const dagId = 'active_refresh_' + randomUUID();
    let start, release, observed, running, lease, calls = 0;
    const started = new Promise((resolve) => { start = resolve; });
    const gate = new Promise((resolve) => { release = resolve; });
    const sawVersion = new Promise((resolve) => { observed = resolve; });
    const first = () => task('first', async () => { calls++; start(); await gate; return 'first'; });
    const originalFirst = first();
    const updatedFirst = first();
    const original = new DAG({ dagId, disableBundleVersioning: true, isPausedUponCreation: false,
      tasks: [originalFirst, task('next', () => 'old').dependsOn(originalFirst)] });
    const updated = new DAG({ dagId, description: 'Updated', disableBundleVersioning: true,
      isPausedUponCreation: false, tasks: [updatedFirst, task('next', () => 'new').dependsOn(updatedFirst)] });
    const executor = new LocalExecutor({ metadataStore: store });
    const getRun = store.getDagRun.bind(store);
    try {
      await store.saveDagDefinition(original.toDefinition());
      await createManualDagRun(store, { dagId, runId: 'run', logicalDate: null, triggeredBy: 'cli' });
      lease = await store.claimDagRunExecutionLease(dagId, 'run', 'queued');
      assert.ok(lease);
      const now = new Date();
      assert.equal(await store.claimQueuedDagRun(dagId, 'run', now, original.maxActiveRuns, undefined, lease), true);
      const record = await store.getDagRunRecord(dagId, 'run');
      running = executor.runClaimed(original, record, now, lease);
      await started;
      await store.saveDagDefinition(updated.toDefinition());
      await store.refreshUnversionedDagRunVersions();
      const version = (await getRun(dagId, 'run')).executionDagVersionId;
      assert.notEqual(version, record.dagRun.createdDagVersionId);
      store.getDagRun = async (...args) => {
        const run = await getRun(...args);
        if (run?.executionDagVersionId === version) observed();
        return run;
      };
      await sawVersion;
      await delay(20);
      release();
      assert.equal((await running).dagRun.state, 'queued');
      await store.releaseDagRunExecutionLease(dagId, 'run', lease);
      lease = undefined;
      const result = await executor.runPersisted(updated, await store.getDagRunRecord(dagId, 'run'));
      assert.equal(result.dagRun.state, 'success');
      assert.equal(result.taskInstances.find((item) => item.taskId === 'next').result, 'new');
      assert.equal(calls, 1);
    } finally {
      release();
      store.getDagRun = getRun;
      await running?.catch(() => {});
      if (lease) await store.releaseDagRunExecutionLease(dagId, 'run', lease);
      try { await store.deleteDagDefinition(dagId); } finally { await store.close(); }
    }
  });
}
