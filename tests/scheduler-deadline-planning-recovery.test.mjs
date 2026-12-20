import assert from 'node:assert/strict';
import test from 'node:test';
import {
  createSqliteMetadataStore, DAG, DeadlineAlert, DeadlineReference, LocalExecutor, SchedulerService, SyncCallback, task,
} from '../dist/index.js';
import { createManualDagRun } from '../dist/manual-dag-run-service.js';

test('a failed deadline lookup leaves the whole run unplanned until retry', { timeout: 30_000 }, async () => {
  const store = createSqliteMetadataStore(':memory:');
  const errors = [];
  const dag = new DAG({ dagId: 'plan_retry', isPausedUponCreation: false, tasks: [task('work', () => 1)],
    deadline: [
      new DeadlineAlert({ name: 'average', reference: DeadlineReference.AVERAGE_RUNTIME({ maxRuns: 1 }),
        intervalMs: 0, callback: new SyncCallback(() => {}) }),
      new DeadlineAlert({ name: 'fixed', reference: DeadlineReference.FIXED_DATETIME(new Date('2100-01-01T00:00:00Z')),
        intervalMs: 0, callback: new SyncCallback(() => {}) }),
    ] });
  const scheduler = new SchedulerService({ dags: [dag], metadataStore: store,
    onError: (error) => errors.push(error.message) });
  const history = store.getRecentSuccessfulDagRunDurations;
  let lease;
  try {
    await store.saveDagDefinition(dag.toDefinition());
    await createManualDagRun(store, { dagId: dag.dagId, runId: 'run', logicalDate: null, triggeredBy: 'cli' });
    lease = await store.claimDagRunExecutionLease(dag.dagId, 'run', 'queued');
    assert.ok(lease);
    assert.equal(await store.claimQueuedDagRun(dag.dagId, 'run', new Date(), dag.maxActiveRuns, undefined, lease), true);
    store.getRecentSuccessfulDagRunDurations = async () => { throw new Error('history unavailable'); };
    const deadlines = () => store.db.selectFrom('dag_run_deadlines').select(['deadline_name as name', 'state'])
      .where('dag_id', '=', dag.dagId).where('run_id', '=', 'run').orderBy('deadline_name').execute();
    await scheduler.runOnce();
    await scheduler.runOnce();
    assert.deepEqual(await deadlines(), []);
    assert.deepEqual(errors, ['history unavailable']);
    store.getRecentSuccessfulDagRunDurations = history;
    await scheduler.runOnce();
    assert.deepEqual(await deadlines(), [{ name: 'average', state: 'skipped' }, { name: 'fixed', state: 'pending' }]);
  } finally {
    store.getRecentSuccessfulDagRunDurations = history;
    await scheduler.stop();
    if (lease) await store.releaseDagRunExecutionLease(dag.dagId, 'run', lease);
    await store.close();
  }
});

test('deadline planning and resolution retry after metadata failures', { timeout: 30_000 }, async () => {
  const store = createSqliteMetadataStore(':memory:');
  const timed = new DAG({ dagId: 'timed', isPausedUponCreation: false, tasks: [task('work', () => 1)],
    deadline: [new DeadlineAlert({ name: 'average', reference: DeadlineReference.AVERAGE_RUNTIME({ maxRuns: 2, minRuns: 1 }),
      intervalMs: 0, callback: new SyncCallback(() => {}) })] });
  const empty = new DAG({ dagId: 'empty', isPausedUponCreation: false, tasks: [task('work', () => 1)] });
  const errors = [];
  const scheduler = new SchedulerService({ dags: [timed, empty], metadataStore: store,
    onError: (error, dagId, runId) => errors.push([error.message, dagId, runId]) });
  const originals = Object.fromEntries([
    'claimQueuedDagRun', 'planDagRunDeadlines', 'planEmptyDagRunDeadlines',
    'getRecentSuccessfulDagRunDurations', 'resolveWaitingDagRunDeadline',
  ].map((name) => [name, store[name].bind(store)]));
  let lease;
  try {
    for (const dag of [timed, empty]) {
      await store.saveDagDefinition(dag.toDefinition());
      await createManualDagRun(store, { dagId: dag.dagId, runId: 'run', logicalDate: null, triggeredBy: 'cli' });
    }
    // Keep both runs queued while the scheduler retries their plans.
    store.claimQueuedDagRun = async () => false;
    store.planDagRunDeadlines = async () => { throw new Error('plan unavailable'); };
    store.planEmptyDagRunDeadlines = async () => { throw new Error('batch unavailable'); };
    await scheduler.runOnce();
    await scheduler.runOnce();
    assert.equal(errors.filter(([message]) => message === 'plan unavailable').length, 1);
    assert.equal(errors.filter(([message]) => message === 'batch unavailable').length, 1);
    store.planDagRunDeadlines = originals.planDagRunDeadlines;
    store.planEmptyDagRunDeadlines = originals.planEmptyDagRunDeadlines;
    await scheduler.runOnce();
    const deadline = () => store.db.selectFrom('dag_run_deadlines').selectAll()
      .where('dag_id', '=', timed.dagId).where('run_id', '=', 'run').executeTakeFirstOrThrow();
    assert.equal((await deadline()).state, 'waiting');
    assert.equal((await store.getDagRun(empty.dagId, 'run')).state, 'queued');

    store.claimQueuedDagRun = originals.claimQueuedDagRun;
    lease = await store.claimDagRunExecutionLease(timed.dagId, 'run', 'queued');
    assert.ok(lease);
    assert.equal(await store.claimQueuedDagRun(timed.dagId, 'run', new Date(), timed.maxActiveRuns, undefined, lease), true);
    store.claimQueuedDagRun = async () => false;
    store.getRecentSuccessfulDagRunDurations = async () => { throw new Error('history unavailable'); };
    await scheduler.runOnce();
    await scheduler.runOnce();
    assert.equal(errors.filter(([message]) => message === 'history unavailable').length, 1);
    assert.equal((await deadline()).state, 'waiting');
    store.getRecentSuccessfulDagRunDurations = originals.getRecentSuccessfulDagRunDurations;
    store.resolveWaitingDagRunDeadline = async () => { throw new Error('resolution unavailable'); };
    await scheduler.runOnce();
    await scheduler.runOnce();
    assert.equal(errors.filter(([message]) => message === 'resolution unavailable').length, 1);
    store.resolveWaitingDagRunDeadline = originals.resolveWaitingDagRunDeadline;
    await scheduler.runOnce();
    assert.equal((await deadline()).state, 'skipped');
  } finally {
    Object.assign(store, originals);
    await scheduler.stop();
    if (lease) await store.releaseDagRunExecutionLease(timed.dagId, 'run', lease);
    await store.close();
  }
});

test('average deadlines share successful run history and remain pending until due', { timeout: 30_000 }, async () => {
  const store = createSqliteMetadataStore(':memory:');
  const reference = DeadlineReference.AVERAGE_RUNTIME({ maxRuns: 2, minRuns: 2 });
  const dag = new DAG({ dagId: 'average_history', isPausedUponCreation: false, tasks: [task('work', () => 1)],
    deadline: ['first', 'second'].map((name) => new DeadlineAlert({
      name, reference, intervalMs: 86_400_000, callback: new SyncCallback(() => assert.fail('not due')),
    })) });
  const scheduler = new SchedulerService({ dags: [dag], metadataStore: store, onError: assert.fail });
  const claim = store.claimQueuedDagRun.bind(store);
  const durations = store.getRecentSuccessfulDagRunDurations.bind(store);
  let lease;
  try {
    const executor = new LocalExecutor({ metadataStore: store });
    for (const runId of ['one', 'two']) {
      assert.equal((await executor.run(dag, { runId })).dagRun.state, 'success');
    }
    await scheduler.runOnce();
    await createManualDagRun(store, { dagId: dag.dagId, runId: 'current', logicalDate: null, triggeredBy: 'cli' });
    store.claimQueuedDagRun = async () => false;
    await scheduler.runOnce();
    store.claimQueuedDagRun = claim;
    lease = await store.claimDagRunExecutionLease(dag.dagId, 'current', 'queued');
    assert.ok(lease);
    assert.equal(await claim(dag.dagId, 'current', new Date(), dag.maxActiveRuns, undefined, lease), true);
    store.claimQueuedDagRun = async () => false;
    let reads = 0;
    store.getRecentSuccessfulDagRunDurations = async (...args) => { reads++; return durations(...args); };
    await scheduler.runOnce();
    assert.equal(reads, 1);
    const current = await store.getDagRun(dag.dagId, 'current');
    const history = await durations(dag.dagId, 2, current.startDate, current.runId);
    assert.equal(history.length, 2);
    const expected = +current.startDate + Math.round((history[0] + history[1]) / 2) + 86_400_000;
    const rows = await store.db.selectFrom('dag_run_deadlines').selectAll()
      .where('dag_id', '=', dag.dagId).where('run_id', '=', 'current').execute();
    assert.equal(rows.length, 2);
    for (const row of rows) {
      assert.equal(row.state, 'pending');
      assert.equal(+new Date(row.deadline_at), expected);
    }
  } finally {
    store.claimQueuedDagRun = claim;
    store.getRecentSuccessfulDagRunDurations = durations;
    await scheduler.stop();
    if (lease) await store.releaseDagRunExecutionLease(dag.dagId, 'current', lease);
    await store.close();
  }
});

test('deadline polling wraps its cursor and includes newly created runs on the next pass', async () => {
  const { DeadlinePoller } = await import('../dist/deadline-polling.js');
  const firstTime = new Date('2026-01-01T00:00:00Z');
  const nextTime = new Date('2026-01-01T00:01:00Z');
  const leaseTime = new Date('2026-01-01T00:02:00Z');
  const first = { dagId: 'dag', runId: 'one', name: 'alert', nextAttemptAt: firstTime };
  const second = { dagId: 'dag', runId: 'two', name: 'alert', nextAttemptAt: firstTime };
  const newer = { dagId: 'dag', runId: 'three', name: 'alert', nextAttemptAt: nextTime };
  const pages = [[first, second], [], [newer]];
  const calls = [];
  let highWater = 0;
  const store = {
    async getDagRunHighWaterMark() { return highWater; },
    async listDueDagRunDeadlines(kind, time, limit, lease, scope, cursor) {
      calls.push({ kind, time, limit, lease, scope, cursor });
      return pages.shift();
    },
  };
  const poller = new DeadlinePoller(store, 'sync', 'team');
  const scope = { dagIds: ['dag'] };
  assert.deepEqual(await poller.poll(firstTime, 2, leaseTime, scope, true), []);
  highWater = 2;
  assert.deepEqual(await poller.poll(firstTime, 2, leaseTime, scope, true), [first, second]);
  highWater = 3;
  assert.deepEqual(await poller.poll(nextTime, 2, leaseTime, scope, true), [newer]);
  assert.deepEqual(calls.map(({ time, cursor }) => [time, cursor]), [
    [firstTime, { throughRunId: 2, bundleBackedOnly: true, teamScope: 'team' }],
    [firstTime, { throughRunId: 2, bundleBackedOnly: true, teamScope: 'team', after: second }],
    [nextTime, { throughRunId: 3, bundleBackedOnly: true, teamScope: 'team' }],
  ]);
  assert.ok(calls.every(({ kind, limit, lease, scope: selected }) =>
    kind === 'sync' && limit === 2 && lease === leaseTime && selected === scope));
});
