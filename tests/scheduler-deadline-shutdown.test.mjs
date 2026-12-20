import assert from 'node:assert/strict';
import test from 'node:test';
import {
  createSqliteMetadataStore, DAG, DeadlineAlert, DeadlineReference, LocalExecutor,
  SchedulerService, SyncCallback, task,
} from '../dist/index.js';
import { keepEventLoopAliveForTest } from './helpers/keep-event-loop-alive.mjs';

function deferred() {
  let resolve;
  const promise = new Promise((done) => { resolve = done; });
  return { promise, resolve };
}

for (const outcome of ['shutdown', 'lease_lost']) {
  test(`a deadline callback handles ${outcome} without recording a retry`, { timeout: 15_000 }, async () => {
    const store = createSqliteMetadataStore(':memory:');
    const started = deferred();
    const resume = deferred();
    const errors = [];
    let callbackSignal;
    const dag = new DAG({
      dagId: 'deadline_' + outcome, isPausedUponCreation: false, tasks: [task('work', () => 1)],
      deadline: [new DeadlineAlert({ name: 'alert', reference: DeadlineReference.FIXED_DATETIME(new Date(0)),
        intervalMs: 0, callback: new SyncCallback(() => {}) })],
    });
    const runner = {
      waitsForCancellation: true,
      async run() { return 1; },
      async runDeadlineCallback(_dag, _name, _context, signal) {
        callbackSignal = signal;
        started.resolve();
        if (outcome === 'shutdown') {
          await new Promise((_, reject) => signal.addEventListener('abort', () => reject(signal.reason), { once: true }));
        } else {
          await resume.promise;
        }
      },
    };
    const scheduler = new SchedulerService({ dags: [dag], metadataStore: store, taskRunner: runner,
      onError: (error) => errors.push(error) });
    const deadline = () => store.db.selectFrom('dag_run_deadlines').selectAll()
      .where('dag_id', '=', dag.dagId).where('run_id', '=', 'run').executeTakeFirstOrThrow();
    try {
      await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
      await scheduler.runOnce();
      await started.promise;
      assert.equal((await deadline()).state, 'running');
      if (outcome === 'shutdown') {
        await scheduler.stop();
        assert.equal(callbackSignal.aborted, true);
        assert.equal((await deadline()).state, 'pending');
        assert.equal((await deadline()).lease_owner, null);
      } else {
        await store.db.updateTable('dag_run_deadlines').set({ lease_owner: 'replacement' })
          .where('dag_id', '=', dag.dagId).where('run_id', '=', 'run').execute();
        resume.resolve();
        for (let attempt = 0; attempt < 100 && !callbackSignal.aborted; attempt++) {
          await new Promise((resolve) => setTimeout(resolve, 5));
        }
        assert.equal(callbackSignal.aborted, true);
        await scheduler.stop();
        assert.equal((await deadline()).lease_owner, 'replacement');
        assert.equal((await deadline()).state, 'running');
      }
      assert.deepEqual(errors, []);
    } finally {
      resume.resolve();
      await scheduler.stop();
      await store.close();
    }
  });
}

test('a deadline callback stops when its heartbeat loses the lease', { timeout: 15_000 }, async (t) => {
  const releaseKeepAlive = keepEventLoopAliveForTest();
  const store = createSqliteMetadataStore(':memory:');
  const started = deferred(), aborted = deferred();
  const errors = [];
  let renewals = 0;
  const dag = new DAG({ dagId: 'deadline_heartbeat', isPausedUponCreation: false, tasks: [task('work', () => 1)],
    deadline: [new DeadlineAlert({ name: 'alert', reference: DeadlineReference.FIXED_DATETIME(new Date(0)),
      intervalMs: 0, callback: new SyncCallback(() => {}) })] });
  const scheduler = new SchedulerService({ dags: [dag], metadataStore: store, taskRunner: {
    async run() { return 1; },
    async runDeadlineCallback(_dag, _name, _context, signal) {
      started.resolve();
      await new Promise((resolve) => signal.addEventListener('abort', resolve, { once: true }));
      aborted.resolve();
      throw signal.reason;
    },
  }, onError: (error) => errors.push(error) });
  try {
    await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    store.renewDagRunDeadlineLease = async () => {
      renewals++;
      await store.db.updateTable('dag_run_deadlines').set({ lease_owner: 'replacement' })
        .where('dag_id', '=', dag.dagId).where('run_id', '=', 'run').execute();
      return false;
    };
    const setTimeoutOriginal = globalThis.setTimeout;
    t.mock.method(globalThis, 'setTimeout', (callback, ms, ...args) =>
      setTimeoutOriginal(callback, ms === 10_000 ? 10 : ms, ...args));
    await scheduler.runOnce();
    await started.promise;
    await aborted.promise;
    await scheduler.stop();
    const deadline = await store.db.selectFrom('dag_run_deadlines').selectAll()
      .where('dag_id', '=', dag.dagId).where('run_id', '=', 'run').executeTakeFirstOrThrow();
    assert.equal(renewals, 1);
    assert.equal(deadline.lease_owner, 'replacement');
    assert.equal(deadline.state, 'running');
    assert.deepEqual(errors, []);
  } finally {
    releaseKeepAlive();
    await scheduler.stop();
    await store.close();
  }
});

test('a deadline callback renews its lease before completing', { timeout: 15_000 }, async (t) => {
  const releaseKeepAlive = keepEventLoopAliveForTest();
  const store = createSqliteMetadataStore(':memory:');
  const renewed = deferred(), resume = deferred();
  const errors = [];
  const dag = new DAG({ dagId: 'deadline_renewal', isPausedUponCreation: false, tasks: [task('work', () => 1)],
    deadline: [new DeadlineAlert({ name: 'alert', reference: DeadlineReference.FIXED_DATETIME(new Date(0)),
      intervalMs: 0, callback: new SyncCallback(() => {}) })] });
  const scheduler = new SchedulerService({ dags: [dag], metadataStore: store, taskRunner: {
    async run() { return 1; },
    async runDeadlineCallback(_dag, _name, _context, signal) {
      await resume.promise;
      assert.equal(signal.aborted, false);
    },
  }, onError: (error) => errors.push(error) });
  const renew = store.renewDagRunDeadlineLease.bind(store);
  const deadline = () => store.db.selectFrom('dag_run_deadlines').selectAll()
    .where('dag_id', '=', dag.dagId).where('run_id', '=', 'run').executeTakeFirstOrThrow();
  try {
    await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    store.renewDagRunDeadlineLease = async (...args) => {
      const result = await renew(...args);
      renewed.resolve({ result, expiresAt: args[4] });
      return result;
    };
    const setTimeoutOriginal = globalThis.setTimeout;
    t.mock.method(globalThis, 'setTimeout', (callback, ms, ...args) =>
      setTimeoutOriginal(callback, ms === 10_000 ? 10 : ms, ...args));
    await scheduler.runOnce();
    const renewal = await renewed.promise;
    assert.equal(renewal.result, true);
    assert.equal((await deadline()).lease_expires_at, renewal.expiresAt.toISOString());
    resume.resolve();
    for (let attempt = 0; attempt < 500 && (await deadline()).state === 'running'; attempt++) {
      await new Promise((resolve) => setTimeout(resolve, 10));
    }
    assert.equal((await deadline()).state, 'delivered');
    assert.deepEqual(errors, []);
  } finally {
    releaseKeepAlive();
    resume.resolve();
    await scheduler.stop();
    await store.close();
  }
});
