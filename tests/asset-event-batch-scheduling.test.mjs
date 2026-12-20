import assert from 'node:assert/strict';
import test from 'node:test';
import { asset, createSqliteMetadataStore, DAG, task } from '../dist/index.js';

test('asset-triggered runs validate and consume large queued and historical event batches', {
  timeout: 120_000,
}, async () => {
  const store = createSqliteMetadataStore(':memory:');
  const source = asset('test://batch-orders');
  const dag = new DAG({ dagId: 'batch_consumer', schedule: source, isPausedUponCreation: false,
    tasks: [task('consume', () => 1)] });
  const now = new Date();
  const run = {
    dagId: dag.dagId, runId: 'asset_run', runType: 'asset_triggered', state: 'queued',
    queuedAt: now, logicalDate: null, partitionKey: null, partitionDate: null,
    dataIntervalStart: null, dataIntervalEnd: null, runAfter: now, startDate: null, endDate: null,
  };
  const event = { type: 'dag_run_state', dagId: dag.dagId, runId: run.runId, state: 'queued', timestamp: now };
  try {
    const historical = await store.createAssetEvent({ asset: source, eventId: 'historical',
      timestamp: new Date(+now - 60_000) });
    await store.saveDagDefinition(dag.toDefinition());
    const queued = [];
    for (let index = 0; index < 501; index++) {
      const record = await store.createAssetEvent({ asset: source, eventId: 'queued_' + index,
        timestamp: new Date(+now + 60_000) });
      queued.push(record.eventId);
    }
    const selected = [historical.eventId, ...queued];
    assert.equal(await store.tryCreateAssetTriggeredDagRun(run, event, {}, 2, selected, [...queued, 'missing']), false);
    assert.equal(await store.getDagRun(dag.dagId, run.runId), null);
    assert.equal(await store.tryCreateAssetTriggeredDagRun(run, event, {}, 2, selected, queued), true);
    const consumed = await store.getAssetEventsForDagRun(dag.dagId, run.runId);
    assert.deepEqual(consumed.map((item) => item.eventId).sort(), selected.sort());
    assert.equal((await store.listQueuedAssetEvents({ dagId: dag.dagId })).totalEntries, 0);
    const next = await store.createAssetEvent({ asset: source, eventId: 'next' });
    const another = { ...run, runId: 'another' };
    const anotherEvent = { ...event, runId: another.runId };
    assert.equal(await store.tryCreateAssetTriggeredDagRun(another, anotherEvent, {}, 1, [next.eventId]), false);
    assert.equal(await store.tryCreateAssetTriggeredDagRun(run, event, {}, 2, [next.eventId]), false);
    await store.setDagSchedulingState(dag.dagId, 'paused');
    assert.equal(await store.tryCreateAssetTriggeredDagRun(another, anotherEvent, {}, 2, [next.eventId]), false);
    assert.equal((await store.listQueuedAssetEvents({ dagId: dag.dagId })).totalEntries, 1);
  } finally { await store.close(); }
});
