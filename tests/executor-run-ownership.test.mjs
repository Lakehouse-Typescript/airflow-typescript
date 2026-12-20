import assert from 'node:assert/strict';
import test from 'node:test';
import { createSqliteMetadataStore, DAG, LocalExecutor, planBackfillRuns, task } from '../dist/index.js';
import { createManualDagRun } from '../dist/manual-dag-run-service.js';
import { DagRunLeaseLostError } from '../dist/dag-run-lease.js';

test('one executor cannot run the same DAG run twice at once', { timeout: 15_000 }, async () => {
  let start, finish;
  const started = new Promise((resolve) => { start = resolve; });
  const gate = new Promise((resolve) => { finish = resolve; });
  const dag = new DAG({ dagId: 'exclusive', tasks: [task('work', async () => { start(); await gate; return 1; })] });
  const executor = new LocalExecutor();
  const running = executor.run(dag, { runId: 'run' });
  try {
    await started;
    await assert.rejects(executor.run(dag, { runId: 'run' }), /already executing/i);
  } finally { finish(); }
  assert.equal((await running).dagRun.state, 'success');
  assert.equal(executor.cancelDagRun(dag.dagId, 'run'), false);
  assert.equal((await executor.run(dag, { runId: 'run' })).dagRun.state, 'success');
});

test('persisted execution rejects missing stores and stale run ownership', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const dag = new DAG({ dagId: 'ownership', isPausedUponCreation: false, tasks: [task('work', () => 1)] });
  try {
    await store.saveDagDefinition(dag.toDefinition());
    const { record } = await createManualDagRun(store, {
      dagId: dag.dagId, runId: 'run', logicalDate: null, triggeredBy: 'cli',
    });
    const memory = new LocalExecutor();
    await assert.rejects(memory.runPersisted(dag, record), /requires a metadata store/i);
    await assert.rejects(memory.runClaimed(dag, record, new Date(), 'token'), /requires a metadata store/i);
    await assert.rejects(memory.resumePersisted(dag, record, []), /requires a metadata store/i);
    const executor = new LocalExecutor({ metadataStore: store });
    await assert.rejects(executor.resumePersisted(dag, record, []), /not running/i);
    await assert.rejects(executor.runClaimed(dag, record, new Date(), 'stale'), DagRunLeaseLostError);
    const result = await executor.runPersisted(dag, record);
    assert.equal(result.dagRun.state, 'success');
    assert.equal(await executor.runPersisted(dag, record), null);
    await assert.rejects(executor.runClaimed(dag, record, new Date(), 'stale'), DagRunLeaseLostError);
  } finally { await store.close(); }
});

test('aborting a persisted run interrupts active work and releases its lease', { timeout: 15_000 }, async () => {
  const store = createSqliteMetadataStore(':memory:');
  const controller = new AbortController();
  const reason = new Error('Run stopped');
  let started, stopped = false;
  const ready = new Promise((resolve) => { started = resolve; });
  const dag = new DAG({ dagId: 'external_abort', isPausedUponCreation: false, tasks: [
    task('work', async ({ signal }) => {
      started();
      await new Promise((resolve) => signal.addEventListener('abort', resolve, { once: true }));
      stopped = true;
    }),
  ] });
  let running;
  try {
    await store.saveDagDefinition(dag.toDefinition());
    const { record } = await createManualDagRun(store, { dagId: dag.dagId, runId: 'run',
      logicalDate: null, triggeredBy: 'cli' });
    running = new LocalExecutor({ metadataStore: store }).runPersisted(dag, record, undefined, controller.signal);
    await ready;
    controller.abort(reason);
    await assert.rejects(running, (error) => error === reason);
    assert.equal(stopped, true);
    assert.equal((await store.getTaskInstance(dag.dagId, 'run', 'work')).state, 'skipped');
    const lease = await store.db.selectFrom('dag_run_execution_leases').select('expires_at')
      .where('dag_id', '=', dag.dagId).where('run_id', '=', 'run').executeTakeFirst();
    assert.ok(lease === undefined || lease.expires_at === new Date(0).toISOString());
  } finally {
    controller.abort(reason);
    await running?.catch(() => {});
    await store.close();
  }
});

test('owned runs stop when lease renewal loses ownership', { timeout: 15_000 }, async (t) => {
  const store = createSqliteMetadataStore(':memory:');
  let start, stopped = false, renewals = 0;
  const ready = new Promise((resolve) => { start = resolve; });
  const dag = new DAG({ dagId: 'owned_lease_lost', tasks: [task('work', async ({ signal }) => {
    start();
    await new Promise((resolve) => signal.addEventListener('abort', resolve, { once: true }));
    stopped = true;
  })] });
  const originalTimeout = globalThis.setTimeout;
  t.mock.method(globalThis, 'setTimeout', (callback, ms, ...args) =>
    originalTimeout(callback, ms === 20_000 ? 10 : ms, ...args));
  store.renewDagRunExecutionLease = async () => { renewals++; await ready; return false; };
  const executor = new LocalExecutor({ metadataStore: store });
  let running;
  try {
    running = executor.run(dag, { runId: 'run' });
    await ready;
    await assert.rejects(running, DagRunLeaseLostError);
    assert.equal(stopped, true);
    assert.equal(renewals, 1);
    assert.notEqual((await store.getDagRun(dag.dagId, 'run')).state, 'failed');
  } finally {
    start();
    executor.cancelDagRun(dag.dagId, 'run');
    await running?.catch(() => {});
    await store.close();
  }
});

for (const completed of [false, true]) {
  test(`a lease cleanup error preserves the run outcome (completed: ${completed})`, async (t) => {
    const store = createSqliteMetadataStore(':memory:');
    const messages = [];
    t.mock.method(console, 'error', (message) => messages.push(message));
    const cleanup = completed ? 'releaseDagRunExecutionLease' : 'expireDagRunExecutionLease';
    store[cleanup] = async () => { throw new Error('Cleanup unavailable'); };
    const reason = new Error('Run stopped');
    const executor = new LocalExecutor({ metadataStore: store });
    const dag = new DAG({ dagId: 'cleanup_' + completed, tasks: [task('work', () => {
      if (!completed) executor.cancelDagRun(dag.dagId, 'run', reason);
      return 1;
    })] });
    try {
      const running = executor.run(dag, { runId: 'run' });
      if (completed) assert.equal((await running).dagRun.state, 'success');
      else await assert.rejects(running, (error) => error === reason);
      assert.equal(messages.length, 1);
      assert.match(messages[0], /Cleanup unavailable/);
    } finally { await store.close(); }
  });
}

test('a queued run remains available when its backfill or admission changes', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const day = new Date('2026-01-01T00:00:00Z');
  let calls = 0;
  const dag = new DAG({ dagId: 'backfill_admission', schedule: '@daily', startDate: day,
    tasks: [task('work', () => ++calls)] });
  const executor = new LocalExecutor({ metadataStore: store });
  const getBackfill = store.getBackfillRecord;
  const claim = store.claimQueuedDagRun;
  try {
    await store.saveDagDefinition(dag.toDefinition());
    const runs = planBackfillRuns(dag.toDefinition(), day, day, false, new Date('2026-01-03T00:00:00Z'));
    const backfill = await store.createBackfill({ dagId: dag.dagId, fromDate: day, toDate: day }, runs);
    const [slot] = (await store.listBackfillDagRunRecords(backfill.id)).items;
    const record = await store.getDagRunRecord(dag.dagId, slot.dagRunId);
    store.getBackfillRecord = async () => null;
    assert.equal(await executor.runPersisted(dag, record), null);
    store.getBackfillRecord = getBackfill;
    store.claimQueuedDagRun = async () => false;
    assert.equal(await executor.runPersisted(dag, record), null);
    assert.equal(calls, 0);
    assert.equal((await store.getDagRun(dag.dagId, slot.dagRunId)).state, 'queued');
    assert.deepEqual(await store.db.selectFrom('dag_run_execution_leases').selectAll().execute(), []);
    store.claimQueuedDagRun = claim;
    assert.equal((await executor.runPersisted(dag, record)).dagRun.state, 'success');
    assert.equal(calls, 1);
  } finally {
    store.getBackfillRecord = getBackfill;
    store.claimQueuedDagRun = claim;
    await store.close();
  }
});

for (const [kind, failure] of [['error', new Error('Renewal unavailable')], ['message', 'Renewal unavailable']]) {
  test(`an owned run retries after ${kind} renewal failure`, { timeout: 15_000 }, async (t) => {
    const store = createSqliteMetadataStore(':memory:');
    const messages = [];
    const renew = store.renewDagRunExecutionLease;
    let renewals = 0, finish;
    const renewed = new Promise((resolve) => { finish = resolve; });
    const originalTimeout = globalThis.setTimeout;
    t.mock.method(globalThis, 'setTimeout', (callback, ms, ...args) =>
      originalTimeout(callback, ms === 20_000 || ms === 1000 ? 10 : ms, ...args));
    t.mock.method(console, 'error', (message) => messages.push(message));
    store.renewDagRunExecutionLease = async function (...args) {
      if (++renewals === 1) throw failure;
      const result = await renew.apply(this, args);
      finish();
      return result;
    };
    const dag = new DAG({ dagId: 'renewal_retry', tasks: [task('work', async () => { await renewed; return 1; })] });
    try {
      const result = await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
      assert.equal(result.dagRun.state, 'success');
      assert.equal(renewals, 2);
      assert.deepEqual(messages, ['Could not renew the execution lease for renewal_retry/run: Renewal unavailable']);
    } finally {
      finish();
      store.renewDagRunExecutionLease = renew;
      await store.close();
    }
  });
}
