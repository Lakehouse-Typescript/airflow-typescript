import assert from 'node:assert/strict';
import test from 'node:test';
import { createSqliteMetadataStore, DAG, LocalExecutor, SchedulerService, task } from '../dist/index.js';

test('scheduler and executor reject invalid runtime configuration', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const dag = new DAG({ dagId: 'configuration', tasks: [task('work', () => 1)] });
  const options = { dags: [dag], metadataStore: store };
  try {
    for (const [config, message] of [
      [{ metadataStore: store }, /at least one DAG/i],
      [{ ...options, dagSource: {}, useSerializedDagDefinitions: true }, /does not accept a DAG source/i],
      [{ ...options, maxActiveRuns: 0 }, /maxActiveRuns/],
      [{ ...options, maxRunsPerDagPerLoop: 0 }, /maxRunsPerDagPerLoop/],
      [{ ...options, pollIntervalMs: 9 }, /pollIntervalMs/],
      [{ ...options, shutdownGracePeriodMs: -1 }, /shutdownGracePeriodMs/],
      [{ ...options, dags: [dag, dag] }, /duplicate DAG ID/i],
      [{ ...options, useSerializedDagDefinitions: true, taskRunner: { async run() {} } }, /pinned bundle execution/i],
    ]) assert.throws(() => new SchedulerService(config), message);
    assert.throws(() => new LocalExecutor({ taskRunners: { broken: {} } }), /runner registrations/i);
    assert.throws(() => new LocalExecutor({ maxConcurrency: 0 }), /maxConcurrency/i);
    const scheduler = new SchedulerService({ ...options, pollIntervalMs: 10 });
    try {
      await assert.rejects(scheduler.runOnce(new Date(NaN)), /scheduler time/i);
      scheduler.start();
      assert.throws(() => scheduler.start(), /already running/i);
    } finally { await scheduler.stop(); }
  } finally { await store.close(); }
});

test('an unavailable executor leaves unversioned runs unchanged until configuration is fixed', { timeout: 30_000 }, async () => {
  const key = 'AIRFLOW__CORE__EXECUTOR';
  const previous = process.env[key];
  process.env[key] = 'LocalExecutor';
  const store = createSqliteMetadataStore(':memory:');
  const errors = [];
  let calls = 0;
  const original = new DAG({ dagId: 'executor_refresh', disableBundleVersioning: true, isPausedUponCreation: false,
    tasks: [task('work', () => ++calls)] });
  const changed = new DAG({ dagId: original.dagId, disableBundleVersioning: true, isPausedUponCreation: false,
    tasks: [task('work', () => 2, { executor: 'MissingExecutor' })] });
  const scheduler = new SchedulerService({ dags: [original], metadataStore: store,
    onError: (error) => errors.push(error.message) });
  try {
    const result = await new LocalExecutor({ metadataStore: store }).run(original, { runId: 'run' });
    await scheduler.runOnce();
    await store.clearTaskInstances(result.taskInstances.map((instance) => ({ dagId: original.dagId, runId: 'run',
      taskId: instance.taskId, mapIndex: instance.mapIndex, maxTries: 1 })));
    const before = await store.getDagRun(original.dagId, 'run');
    await store.saveDagDefinition(changed.toDefinition());
    await scheduler.runOnce();
    await scheduler.runOnce();
    assert.equal((await store.getDagRun(original.dagId, 'run')).executionDagVersionId, before.executionDagVersionId);
    assert.equal(errors.filter((message) => /needs an executor configuration update/.test(message)).length, 1);
    await store.saveDagDefinition(original.toDefinition());
    await scheduler.runOnce();
    for (let attempt = 0; attempt < 200 && (await store.getDagRun(original.dagId, 'run')).state !== 'success'; attempt++) {
      await new Promise((resolve) => setTimeout(resolve, 10));
    }
    assert.equal((await store.getDagRun(original.dagId, 'run')).state, 'success');
    assert.equal(calls, 2);
  } finally {
    await scheduler.stop();
    await store.close();
    if (previous === undefined) delete process.env[key]; else process.env[key] = previous;
  }
});
