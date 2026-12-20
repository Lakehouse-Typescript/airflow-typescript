import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import { createPostgresMetadataStore, createSqliteMetadataStore, DAG, planBackfillRuns, task } from '../dist/index.js';

const date = (day) => new Date(Date.UTC(2026, 0, day));

for (const dialect of ['sqlite', 'postgres']) {
  test(`${dialect} claims only eligible DAG runs within their own capacity limits`, {
    skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL,
  }, async () => {
    const store = dialect === 'sqlite' ? createSqliteMetadataStore(':memory:')
      : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
    const ids = ['primary', 'other'].map((name) => `claim_${name}_${randomUUID()}`);
    const dags = ids.map((dagId) => new DAG({ dagId, schedule: '@daily', startDate: date(1),
      isPausedUponCreation: false, tasks: [task('work', () => 1)] }));
    try {
      for (const dag of dags) await store.saveDagDefinition(dag.toDefinition());
      const runs = planBackfillRuns(dags[0].toDefinition(), date(1), date(3), false, date(20));
      const backfill = await store.createBackfill({ dagId: ids[0], fromDate: date(1), toDate: date(3), maxActiveRuns: 1 }, runs);
      const slots = (await store.listBackfillDagRunRecords(backfill.id)).items;
      const [first, second] = slots.map((slot) => slot.dagRunId);
      const claim = (dagId, runId, scope, allowPaused = false) =>
        store.claimQueuedDagRun(dagId, runId, date(10), 1, scope, undefined, allowPaused);
      assert.equal(await claim(ids[0], first, { id: backfill.id + 100_000, maxActiveRuns: 1 }), false);
      assert.equal(await claim(ids[1], first, backfill), false);
      assert.equal(await claim(ids[0], first), false);
      await store.setBackfillPaused(backfill.id, true);
      assert.equal(await claim(ids[0], first, backfill), false);
      await store.setBackfillPaused(backfill.id, false);
      await store.setDagSchedulingState(ids[0], 'paused');
      assert.equal(await claim(ids[0], first, backfill), false);
      assert.equal(await claim(ids[0], first, backfill, true), true);
      await store.setDagSchedulingState(ids[0], 'active');
      assert.equal(await claim(ids[0], first, backfill), false);
      assert.equal(await claim(ids[0], second, { ...backfill, maxActiveRuns: 5 }), false);

      for (const [runId, runAfter] of [['scheduled_1', date(2)], ['scheduled_2', date(3)], ['future', date(11)]]) {
        const run = { dagId: ids[0], runId, runType: 'scheduled', state: 'queued', queuedAt: date(1),
          logicalDate: null, partitionKey: null, partitionDate: null, dataIntervalStart: null,
          dataIntervalEnd: null, runAfter, startDate: null, endDate: null };
        await store.createDagRun(run, { type: 'dag_run_state', dagId: ids[0], runId, state: 'queued', timestamp: date(1) }, {});
      }
      assert.equal(await claim(ids[0], 'future'), false);
      assert.equal(await claim(ids[0], 'scheduled_1'), true);
      assert.equal(await claim(ids[0], 'scheduled_2'), false);
      await store.setDagRunState(ids[0], 'scheduled_1', 'success', dags[0].toDefinition().tasks, date(10));
      assert.equal(await claim(ids[0], 'scheduled_2'), true);
      await store.cancelBackfill(backfill.id, date(10));
      assert.equal(await claim(ids[0], second, backfill), false);
    } finally {
      try { for (const id of ids) await store.deleteDagDefinition(id); } finally { await store.close(); }
    }
  });
}
