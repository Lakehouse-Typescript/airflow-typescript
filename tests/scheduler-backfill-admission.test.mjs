import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { setTimeout as delay } from 'node:timers/promises';
import test from 'node:test';
import { createSqliteMetadataStore, DAG, planBackfillRuns, SchedulerService, task } from '../dist/index.js';

test('a queued backfill releases its run lease when the backfill record disappears', { timeout: 20_000 }, async () => {
  const store = createSqliteMetadataStore(':memory:');
  const start = new Date('2026-01-01T00:00:00Z');
  const now = new Date('2026-01-05T00:00:00Z');
  const dag = new DAG({ dagId: 'backfill_admission_' + randomUUID(), startDate: start,
    schedule: '@daily', isPausedUponCreation: false, tasks: [task('work', () => 'done')] });
  const errors = [];
  const scheduler = new SchedulerService({ dags: [dag], metadataStore: store, onError: error => errors.push(error) });
  const readBackfill = store.getBackfillRecord.bind(store);
  let available = false, lease, runId;
  try {
    await store.saveDagDefinition(dag.toDefinition());
    const runs = planBackfillRuns(dag.toDefinition(), start, start, false, now);
    const backfill = await store.createBackfill({ dagId: dag.dagId, fromDate: start, toDate: start }, runs);
    const [slot] = (await store.listBackfillDagRunRecords(backfill.id)).items;
    runId = slot.dagRunId;
    store.getBackfillRecord = async id => available ? readBackfill(id) : null;
    await scheduler.runOnce(now);
    assert.equal((await store.getDagRun(dag.dagId, slot.dagRunId)).state, 'queued');
    lease = await store.claimDagRunExecutionLease(dag.dagId, slot.dagRunId, 'queued');
    assert.ok(lease);
    await store.releaseDagRunExecutionLease(dag.dagId, slot.dagRunId, lease);
    lease = undefined;

    available = true;
    await scheduler.runOnce(now);
    const deadline = Date.now() + 10_000;
    while (Date.now() < deadline && (await store.getDagRun(dag.dagId, slot.dagRunId)).state !== 'success') {
      await delay(10);
    }
    assert.equal((await store.getDagRun(dag.dagId, slot.dagRunId)).state, 'success');
    assert.deepEqual(errors, []);
  } finally {
    store.getBackfillRecord = readBackfill;
    if (lease) await store.releaseDagRunExecutionLease(dag.dagId, runId, lease);
    await scheduler.stop();
    await store.close();
  }
});
