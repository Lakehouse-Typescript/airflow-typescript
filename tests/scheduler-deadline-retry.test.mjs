import assert from 'node:assert/strict';
import { setTimeout as delay } from 'node:timers/promises';
import test from 'node:test';
import {
  createSqliteMetadataStore, DAG, DeadlineAlert, DeadlineReference, LocalExecutor,
  SchedulerService, SyncCallback, task,
} from '../dist/index.js';

test('scheduler retries failed deadline callbacks and skips out-of-range deadlines', { timeout: 120_000 }, async () => {
  const store = createSqliteMetadataStore(':memory:');
  const errors = [];
  let attempts = 0;
  const reference = DeadlineReference.FIXED_DATETIME(new Date(0));
  const dag = new DAG({ dagId: 'deadline_retry', isPausedUponCreation: false, tasks: [task('work', () => 1)],
    deadline: [
      new DeadlineAlert({ name: 'retry', reference, intervalMs: 0, callback: new SyncCallback(({ context }) => {
        assert.equal(context.dag_run.runId, 'run');
        assert.equal(context.deadline.name, 'retry');
        if (++attempts === 1) throw new Error('temporary failure');
      }) }),
      new DeadlineAlert({ name: 'overflow', reference: DeadlineReference.DAGRUN_QUEUED_AT,
        intervalMs: 8_640_000_000_000_000, callback: new SyncCallback(() => assert.fail('unreachable')) }),
    ],
  });
  const scheduler = new SchedulerService({ dags: [dag], metadataStore: store,
    onError: (error, dagId, runId) => errors.push([error.message, dagId, runId]) });
  const deadlines = async () => Object.fromEntries((await store.db.selectFrom('dag_run_deadlines')
    .selectAll().where('dag_id', '=', dag.dagId).execute()).map((row) => [row.deadline_name, row]));
  const waitFor = async (state) => {
    for (let attempt = 0; attempt < 200; attempt++) {
      const row = (await deadlines()).retry;
      if (row?.state === state && attempts > 0) return row;
      await delay(25);
    }
    assert.fail('Deadline did not reach ' + state + ': ' + JSON.stringify(await deadlines()));
  };
  try {
    const result = await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    assert.equal(result.dagRun.state, 'success');
    await scheduler.runOnce();
    const pending = await waitFor('pending');
    assert.equal(pending.attempts, 1);
    assert.ok(new Date(pending.next_attempt_at).getTime() > Date.now());
    assert.equal((await deadlines()).overflow.state, 'skipped');
    assert.ok(errors.some(([message]) => message === 'temporary failure'));
    assert.ok(errors.some(([message]) => /outside the supported date range/.test(message)));
    await scheduler.runOnce();
    assert.equal(attempts, 1);
    await store.db.updateTable('dag_run_deadlines').set({ next_attempt_at: new Date(0).toISOString() })
      .where('dag_id', '=', dag.dagId).where('deadline_name', '=', 'retry').execute();
    await scheduler.runOnce();
    const delivered = await waitFor('delivered');
    assert.equal(delivered.attempts, 2);
    assert.equal(attempts, 2);
  } finally { await scheduler.stop(); await store.close(); }
});

for (const failure of ['deleted run', 'unavailable version']) {
  test(`deadline polling recovers when the ${failure} changes after polling`, { timeout: 30_000 }, async () => {
    const store = createSqliteMetadataStore(':memory:');
    const errors = [];
    let calls = 0;
    const dag = new DAG({ dagId: 'deadline_resolution', isPausedUponCreation: false,
      tasks: [task('work', () => 1)], deadline: [new DeadlineAlert({
        name: 'alert', reference: DeadlineReference.FIXED_DATETIME(new Date(0)), intervalMs: 0,
        callback: new SyncCallback(() => { calls++; }),
      })] });
    const scheduler = new SchedulerService({ dags: [dag], metadataStore: store,
      onError: (error) => errors.push(error.message) });
    const listDue = store.listDueDagRunDeadlines.bind(store);
    const getRun = store.getDagRunRecord.bind(store);
    const getVersion = store.getDagVersionById.bind(store);
    let armed = true;
    let polled = false;
    let injected = false;
    let suppressPolling = true;
    store.listDueDagRunDeadlines = async (...args) => {
      if (suppressPolling) return [];
      const rows = await listDue(...args);
      if (armed && rows.length > 0) polled = true;
      return rows;
    };
    store.getDagRunRecord = async (...args) => {
      if (polled && armed && failure === 'deleted run') {
        armed = false;
        injected = true;
        return null;
      }
      return await getRun(...args);
    };
    store.getDagVersionById = async (...args) => {
      if (polled && armed && failure === 'unavailable version') {
        armed = false;
        injected = true;
        throw new Error('version unavailable');
      }
      return await getVersion(...args);
    };
    try {
      await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
      await scheduler.runOnce();
      suppressPolling = false;
      await scheduler.runOnce();
      assert.equal(injected, true);
      assert.equal(calls, 0);
      for (let attempt = 0; attempt < 20 && calls === 0; attempt++) {
        await scheduler.runOnce();
        await delay(10);
      }
      assert.equal(calls, 1);
      if (failure === 'unavailable version') assert.ok(errors.includes('version unavailable'));
    } finally { await scheduler.stop(); await store.close(); }
  });
}
