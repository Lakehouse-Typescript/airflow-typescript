import assert from 'node:assert/strict';
import { setTimeout as delay } from 'node:timers/promises';
import test from 'node:test';
import {
  createSqliteMetadataStore, DAG, DeadlineAlert, DeadlineReference, LocalExecutor,
  SchedulerService, SyncCallback, task,
} from '../dist/index.js';

test('a deadline records a non-Error rejection and retries it', { timeout: 20_000 }, async () => {
  const store = createSqliteMetadataStore(':memory:');
  const errors = [];
  let attempts = 0;
  const dag = new DAG({ dagId: 'deadline_rejection', isPausedUponCreation: false, tasks: [task('work', () => 1)],
    deadline: [new DeadlineAlert({ name: 'alert', reference: DeadlineReference.FIXED_DATETIME(new Date(0)), intervalMs: 0,
      callback: new SyncCallback(() => { if (++attempts === 1) throw 'callback unavailable'; }) })] });
  const scheduler = new SchedulerService({ dags: [dag], metadataStore: store, onError: error => errors.push(error) });
  const deadline = () => store.db.selectFrom('dag_run_deadlines').selectAll()
    .where('dag_id', '=', dag.dagId).where('run_id', '=', 'run').executeTakeFirst();
  try {
    await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    await scheduler.runOnce();
    let row;
    const limit = Date.now() + 10_000;
    do { row = await deadline(); if (row?.state === 'pending' && row.attempts === 1) break; await delay(10); }
    while (Date.now() < limit);
    assert.equal(row?.state, 'pending');
    assert.equal(row.attempts, 1);
    assert.deepEqual(JSON.parse(row.last_error_json).value, {
      name: 'Error', message: 'callback unavailable', stack: null,
    });
    assert.deepEqual(errors, ['callback unavailable']);
    await store.db.updateTable('dag_run_deadlines').set({ next_attempt_at: new Date(0).toISOString() })
      .where('dag_id', '=', dag.dagId).where('run_id', '=', 'run').execute();
    await scheduler.runOnce();
    do { row = await deadline(); if (row?.state === 'delivered') break; await delay(10); }
    while (Date.now() < limit);
    assert.equal(row?.state, 'delivered');
    assert.equal(attempts, 2);
  } finally { await scheduler.stop(); await store.close(); }
});
