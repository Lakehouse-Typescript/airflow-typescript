import assert from 'node:assert/strict';
import { setTimeout as delay } from 'node:timers/promises';
import test from 'node:test';
import { createSqliteMetadataStore, DAG, SchedulerService, task } from '../dist/index.js';
import { createManualDagRun } from '../dist/manual-dag-run-service.js';

async function until(check) {
  const deadline = Date.now() + 15_000;
  while (Date.now() < deadline) {
    if (await check()) return;
    await delay(10);
  }
  assert.fail('Scheduler did not reach the expected state.');
}

test('a lease release failure preserves the completed run and reports the error', { timeout: 30_000 }, async () => {
  const store = createSqliteMetadataStore(':memory:');
  const dag = new DAG({ dagId: 'release_failure', isPausedUponCreation: false, tasks: [task('work', () => 42)] });
  const errors = [];
  const scheduler = new SchedulerService({ dags: [dag], metadataStore: store,
    onError: (error, dagId, runId) => errors.push([error.message, dagId, runId]) });
  const release = store.releaseDagRunExecutionLease;
  try {
    await scheduler.runOnce();
    await createManualDagRun(store, { dagId: dag.dagId, runId: 'run', logicalDate: null, triggeredBy: 'cli' });
    store.releaseDagRunExecutionLease = async () => { throw new Error('Release unavailable'); };
    await scheduler.runOnce();
    await until(() => errors.length > 0);
    assert.deepEqual(errors, [['Release unavailable', dag.dagId, 'run']]);
    assert.equal((await store.getDagRun(dag.dagId, 'run')).state, 'success');
    assert.equal((await store.getTaskInstance(dag.dagId, 'run', 'work')).result, 42);
  } finally {
    store.releaseDagRunExecutionLease = release;
    await scheduler.stop();
    await store.close();
  }
});


test('queued runs recover from transient claim errors and competing claims', { timeout: 30_000 }, async () => {
  const store = createSqliteMetadataStore(':memory:');
  const dag = new DAG({ dagId: 'claim_recovery', isPausedUponCreation: false, tasks: [task('work', () => 42)] });
  const errors = [];
  const scheduler = new SchedulerService({ dags: [dag], metadataStore: store,
    onError: (error, dagId, runId) => errors.push([error.message, dagId, runId]) });
  const claim = store.claimQueuedDagRun;
  let attempts = 0;
  store.claimQueuedDagRun = async function (...args) {
    attempts++;
    if (attempts === 1) throw new Error('Claim unavailable');
    if (attempts === 2) return false;
    return await claim.apply(this, args);
  };
  try {
    await scheduler.runOnce();
    await createManualDagRun(store, { dagId: dag.dagId, runId: 'run', logicalDate: null, triggeredBy: 'cli' });
    await scheduler.runOnce();
    assert.deepEqual(errors, [['Claim unavailable', dag.dagId, 'run']]);
    assert.equal((await store.getDagRun(dag.dagId, 'run')).state, 'queued');
    await scheduler.runOnce();
    assert.equal((await store.getDagRun(dag.dagId, 'run')).state, 'queued');
    await scheduler.runOnce();
    await until(async () => (await store.getDagRun(dag.dagId, 'run')).state === 'success');
    assert.equal(attempts, 3);
    assert.equal((await store.getTaskInstance(dag.dagId, 'run', 'work')).result, 42);
  } finally {
    store.claimQueuedDagRun = claim;
    await scheduler.stop();
    await store.close();
  }
});
