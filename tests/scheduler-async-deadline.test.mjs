import assert from 'node:assert/strict';
import { setTimeout as delay } from 'node:timers/promises';
import test from 'node:test';
import {
  AsyncCallback, createSqliteMetadataStore, DAG, DeadlineAlert, DeadlineReference, LocalExecutor, SchedulerService, task,
  TriggererService,
} from '../dist/index.js';
import { createDeadlineRunContext } from '../dist/deadlines.js';

test('scheduler retries async deadline dispatch when the triggerer has capacity', { timeout: 30_000 }, async () => {
  const store = createSqliteMetadataStore(':memory:');
  const calls = [], errors = [];
  const reference = DeadlineReference.FIXED_DATETIME(new Date(0));
  const dag = new DAG({ dagId: 'async_deadlines', isPausedUponCreation: false, tasks: [task('work', () => 1)],
    deadline: ['first', 'second'].map((name) => new DeadlineAlert({ name, reference, intervalMs: 0,
      callback: new AsyncCallback(({ context }) => { calls.push([context.dag_run.runId, context.deadline.name]); }) })),
  });
  const scheduler = new SchedulerService({ dags: [dag], metadataStore: store, embeddedTriggerer: true,
    onError: (error) => errors.push(error.message) });
  const dispatch = scheduler.triggerer.dispatchDeadlineCallback.bind(scheduler.triggerer);
  try {
    await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    let attempts = 0;
    scheduler.triggerer.dispatchDeadlineCallback = async () => { attempts++; return false; };
    await scheduler.runOnce();
    assert.equal(attempts, 1);
    assert.deepEqual(calls, []);
    scheduler.triggerer.dispatchDeadlineCallback = dispatch;
    await scheduler.runOnce();
    const deadline = Date.now() + 10_000;
    while (calls.length < 2 && Date.now() < deadline) await delay(10);
    assert.deepEqual(calls.sort(), [['run', 'first'], ['run', 'second']]);
    assert.deepEqual(errors, []);
  } finally {
    scheduler.triggerer.dispatchDeadlineCallback = dispatch;
    await scheduler.stop();
    await store.close();
  }
});

for (const outcome of ['renewed', 'lost']) {
  test(`async deadline callbacks handle a ${outcome} lease`, { timeout: 30_000 }, async () => {
    const store = createSqliteMetadataStore(':memory:');
    const errors = [];
    let resume, started, renewals = 0, aborted = false;
    const ready = new Promise((resolve) => { started = resolve; });
    const gate = new Promise((resolve) => { resume = resolve; });
    const triggerer = new TriggererService({ metadataStore: store, leaseDurationMs: outcome === 'renewed' ? 3000 : 1000,
      onError: (error) => errors.push(error.message) });
    const renew = store.renewDagRunDeadlineLease.bind(store);
    store.renewDagRunDeadlineLease = async (...args) => {
      renewals++;
      if (outcome === 'lost') return false;
      if (renewals === 1) throw new Error('Renewal temporarily unavailable');
      const result = await renew(...args);
      resume();
      return result;
    };
    const dag = new DAG({ dagId: 'deadline_lease', tasks: [task('work', () => 1)] });
    try {
      await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
      const now = new Date();
      await store.planDagRunDeadlines(dag.dagId, 'run', now, [{
        name: 'alert', state: 'pending', deadlineAt: new Date(0), intervalMs: 0,
        reference: DeadlineReference.FIXED_DATETIME(new Date(0)), callbackKind: 'async', queue: 'default',
      }]);
      const [deadline] = await store.listDueDagRunDeadlines('async', now, 1, now);
      const run = await store.getDagRun(dag.dagId, 'run');
      assert.ok(await triggerer.dispatchDeadlineCallback({
        deadline, callback: new AsyncCallback(() => {}), context: createDeadlineRunContext(run, deadline),
        callbackRunner: async (_, signal) => {
          signal.addEventListener('abort', () => { aborted = true; resume(); }, { once: true });
          started();
          await gate;
        },
      }));
      await ready;
      const until = Date.now() + 10_000;
      while (triggerer.availableCapacity !== triggerer.maxConcurrency && Date.now() < until) await delay(10);
      assert.equal(triggerer.availableCapacity, triggerer.maxConcurrency);
      const row = await store.db.selectFrom('dag_run_deadlines').selectAll()
        .where('dag_id', '=', dag.dagId).where('run_id', '=', 'run').executeTakeFirstOrThrow();
      assert.equal(row.state, outcome === 'renewed' ? 'delivered' : 'running');
      assert.equal(aborted, outcome === 'lost');
      assert.equal(renewals, outcome === 'renewed' ? 2 : 1);
      assert.deepEqual(errors, outcome === 'renewed' ? ['Renewal temporarily unavailable'] : []);
    } finally {
      resume();
      await triggerer.stop();
      await store.close();
    }
  });
}
