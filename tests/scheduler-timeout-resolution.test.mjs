import assert from 'node:assert/strict';
import test from 'node:test';
import { createSqliteMetadataStore, DAG, LocalExecutor, SchedulerService, task } from '../dist/index.js';

test('a timeout write failure leaves the run available for the next scheduler tick', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const dag = new DAG({ dagId: 'timeout_write', isPausedUponCreation: false, dagRunTimeoutMs: 1000,
    tasks: [task('work', () => 1)] });
  const scheduler = new SchedulerService({ dags: [dag], metadataStore: store });
  const update = store.setDagRunState;
  try {
    await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    await store.db.updateTable('dag_runs').set({
      state: 'running', start_date: new Date(Date.now() - 60_000).toISOString(), end_date: null,
    }).where('dag_id', '=', dag.dagId).where('run_id', '=', 'run').execute();
    store.setDagRunState = async function (...args) {
      if (args[5]?.timedOut) throw new Error('Timeout storage unavailable');
      return update.apply(this, args);
    };
    await assert.rejects(scheduler.runOnce(), /Timeout storage unavailable/);
    assert.equal((await store.getDagRun(dag.dagId, 'run')).state, 'running');
    store.setDagRunState = update;
    await scheduler.runOnce();
    assert.equal((await store.getDagRun(dag.dagId, 'run')).state, 'failed');
  } finally {
    store.setDagRunState = update;
    await scheduler.stop();
    await store.close();
  }
});

test('timeout checks retry unavailable DAG versions without duplicating errors', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const dag = new DAG({ dagId: 'timeout_resolution', isPausedUponCreation: false, dagRunTimeoutMs: 1000,
    tasks: [task('work', () => 1)] });
  const errors = [];
  const scheduler = new SchedulerService({ dags: [dag], metadataStore: store,
    onError: (error, dagId, runId) => errors.push([error.message, dagId, runId]) });
  const readVersion = store.getDagVersionById;
  let lease;
  try {
    await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    await store.db.updateTable('dag_runs').set({ state: 'running',
      start_date: new Date(Date.now() - 60_000).toISOString(), end_date: null }).execute();
    await store.db.updateTable('task_instances').set({ state: 'none', end_date: null }).execute();
    lease = await store.claimDagRunExecutionLease(dag.dagId, 'run', 'running');
    assert.ok(lease);
    store.getDagVersionById = async () => { throw new Error('Version storage unavailable'); };
    await scheduler.runOnce();
    const firstErrors = [...errors];
    await scheduler.runOnce();
    assert.equal((await store.getDagRun(dag.dagId, 'run')).state, 'running');
    assert.ok(firstErrors.length > 0);
    assert.ok(firstErrors.every(([message, dagId, runId]) =>
      message === 'Version storage unavailable' && dagId === dag.dagId && runId === 'run'));
    assert.deepEqual(errors, firstErrors);
    store.getDagVersionById = readVersion;
    await scheduler.runOnce();
    assert.equal((await store.getDagRun(dag.dagId, 'run')).state, 'failed');
  } finally {
    store.getDagVersionById = readVersion;
    await scheduler.stop();
    if (lease) await store.releaseDagRunExecutionLease(dag.dagId, 'run', lease);
    await store.close();
  }
});
