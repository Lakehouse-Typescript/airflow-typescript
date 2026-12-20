import assert from 'node:assert/strict';
import test from 'node:test';
import { createSqliteMetadataStore, DAG, planBackfillRuns, task } from '../dist/index.js';
import { createManualDagRun } from '../dist/manual-dag-run-service.js';

const date = (day) => new Date(Date.UTC(2026, 0, day));

test('deadline planning validates every entry before changing stored plans', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const dag = new DAG({ dagId: 'deadline_validation', tasks: [task('work', () => 1)] });
  const deadline = { name: 'alert', reference: { kind: 'dagrun_queued_at' }, intervalMs: 0,
    callbackKind: 'async', queue: 'default', deadlineAt: date(2), state: 'pending' };
  try {
    await store.saveDagDefinition(dag.toDefinition());
    await createManualDagRun(store, { dagId: dag.dagId, runId: 'run', logicalDate: null, triggeredBy: 'cli' });
    const plan = (time, entries) => store.planDagRunDeadlines(dag.dagId, 'run', time, entries);
    await plan(date(1), [deadline]);
    for (const [time, entries, error] of [
      [new Date(NaN), [deadline], /plan time/], [date(1), [deadline, deadline], /unique/],
      [date(1), [{ ...deadline, intervalMs: 1.5 }], /intervals/],
      [date(1), [{ ...deadline, deadlineAt: new Date(NaN) }], /valid Date/],
      [date(1), [{ ...deadline, deadlineAt: null }], /requires a deadline time/],
    ]) await assert.rejects(plan(time, entries), error);
    await assert.rejects(store.planDagRunDeadlines(dag.dagId, 'run', date(1)), /run and deadline plan/);
    const rows = await store.db.selectFrom('dag_run_deadlines').select(['deadline_name', 'state'])
      .where('dag_id', '=', dag.dagId).execute();
    assert.deepEqual(rows, [{ deadline_name: 'alert', state: 'pending' }]);
  } finally { await store.close(); }
});

test('backfill management validates IDs, ordering and update times', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const dag = new DAG({ dagId: 'backfill_validation', schedule: '@daily', startDate: date(1),
    isPausedUponCreation: false, tasks: [task('work', () => 1)] });
  try {
    await store.saveDagDefinition(dag.toDefinition());
    const options = { dagId: dag.dagId, fromDate: date(1), toDate: date(1) };
    const runs = planBackfillRuns(dag.toDefinition(), date(1), date(1), false, date(5));
    const backfill = await store.createBackfill(options, runs, date(4));
    await assert.rejects(store.createBackfill({ ...options, maxActiveRuns: 0 }, runs), /maxActiveRuns/);
    await assert.rejects(store.createBackfill(options, runs, new Date(NaN)), /creation time/);
    for (const operation of [() => store.getBackfillRecord(0), () => store.listBackfillDagRunRecords(-1),
      () => store.setBackfillPaused(0, true), () => store.cancelBackfill(0)]) {
      await assert.rejects(operation(), /Backfill ID/);
    }
    await assert.rejects(store.listBackfills(dag.dagId, { orderBy: ['unknown'] }), /order_by/);
    await assert.rejects(store.listBackfillDagRunRecords(backfill.id, { orderBy: [] }), /order_by/);
    await assert.rejects(store.setBackfillPaused(backfill.id, 'yes'), /boolean/);
    await assert.rejects(store.setBackfillPaused(backfill.id, true, new Date(NaN)), /update time/);
    await assert.rejects(store.cancelBackfill(backfill.id, new Date(NaN)), /cancellation time/);
    assert.equal(await store.setBackfillPaused(backfill.id + 1, true), false);
    assert.equal(await store.cancelBackfill(backfill.id + 1), null);
    assert.equal((await store.getBackfillRecord(backfill.id)).state, 'active');
  } finally { await store.close(); }
});
