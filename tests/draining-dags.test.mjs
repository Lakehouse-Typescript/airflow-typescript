import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import { createPostgresMetadataStore, createSqliteMetadataStore, DAG, planBackfillRuns, task } from '../dist/index.js';
import { createManualDagRun } from '../dist/manual-dag-run-service.js';

const date = (day) => new Date(Date.UTC(2026, 0, day));

for (const dialect of ['sqlite', 'postgres']) {
  test(`${dialect} draining waits for runs and backfills within the scheduler scope`, {
    skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL,
  }, async () => {
    const store = dialect === 'sqlite' ? createSqliteMetadataStore(':memory:')
      : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
    const ids = ['run', 'backfill', 'other'].map((name) => `drain_${name}_${randomUUID()}`);
    const dags = ids.map((dagId) => new DAG({ dagId, schedule: '@daily', startDate: date(1),
      isPausedUponCreation: false, tasks: [task('work', () => 1)] }));
    try {
      for (const dag of dags) await store.saveDagDefinition(dag.toDefinition());
      await createManualDagRun(store, { dagId: ids[0], runId: 'manual', logicalDate: null, triggeredBy: 'cli' });
      const runs = planBackfillRuns(dags[1].toDefinition(), date(1), date(1), false, date(5));
      const backfill = await store.createBackfill({ dagId: ids[1], fromDate: date(1), toDate: date(1) }, runs);
      await store.db.updateTable('dag_runs').set({ state: 'success', end_date: date(3).toISOString() })
        .where('backfill_id', '=', backfill.id).execute();
      for (const id of ids) await store.setDagSchedulingState(id, 'draining');
      await assert.rejects(store.reconcileDrainingDags(undefined, new Date(NaN)), /valid Date/);
      assert.equal(await store.reconcileDrainingDags({ dagIds: [ids[0], ids[1]] }, date(4)), 0);
      assert.equal((await store.getDagDefinitionRecord(ids[2])).schedulingState, 'draining');
      await store.setDagRunState(ids[0], 'manual', 'failed', dags[0].toDefinition().tasks, date(4));
      assert.equal(await store.reconcileDrainingDags({ dagIds: [ids[0], ids[1]] }, date(4)), 1);
      assert.equal((await store.getDagDefinitionRecord(ids[0])).schedulingState, 'paused');
      assert.equal((await store.getDagDefinitionRecord(ids[1])).schedulingState, 'draining');
      await store.reconcileBackfillStates(date(4));
      assert.equal((await store.getBackfillRecord(backfill.id)).state, 'completed');
      assert.equal(await store.reconcileDrainingDags({ dagIds: [ids[1]] }, date(5)), 1);
      assert.equal(await store.reconcileDrainingDags({ dagIds: [ids[1]] }, date(5)), 0);
      assert.equal((await store.listEventLogs({ dagId: ids[1], event: 'drain_completed' })).totalEntries, 1);
      assert.equal((await store.getDagDefinitionRecord(ids[2])).schedulingState, 'draining');
    } finally {
      try { for (const id of ids) await store.deleteDagDefinition(id); } finally { await store.close(); }
    }
  });
}
