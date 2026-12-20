import assert from 'node:assert/strict';
import test from 'node:test';
import { asset, createSqliteMetadataStore, DAG, PartitionedAssetTimetable, SchedulerService, task } from '../dist/index.js';

test('simultaneous asset alternatives use a stable selection order', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const a = asset('test://ordered/a'), b = asset('test://ordered/b');
  const dag = new DAG({ dagId: 'asset_order', isPausedUponCreation: false, schedule: b.or(a),
    batchAssetEvents: false, tasks: [task('work', () => 1)] });
  const scheduler = new SchedulerService({ dags: [dag], metadataStore: store, maxRunsPerDagPerLoop: 1 });
  try {
    await scheduler.runOnce();
    const timestamp = new Date();
    const second = await store.createAssetEvent({ asset: b, timestamp });
    const first = await store.createAssetEvent({ asset: a, timestamp });
    for (const expected of [first, second]) {
      await scheduler.runOnce();
      const runs = await store.listDagRuns(dag.dagId);
      const events = await Promise.all(runs.map((run) => store.getAssetEventsForDagRun(dag.dagId, run.runId)));
      assert.ok(events.some((items) => items.length === 1 && items[0].eventId === expected.eventId));
    }
    assert.equal((await store.listDagRuns(dag.dagId)).length, 2);
  } finally { await scheduler.stop(); await store.close(); }
});

test('simultaneous partition events are ordered by partition and event ID', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const source = asset('test://ordered/partition');
  const dag = new DAG({ dagId: 'partition_order', isPausedUponCreation: false,
    schedule: new PartitionedAssetTimetable({ assets: source, batchAssetEvents: false }),
    tasks: [task('work', () => 1)] });
  const scheduler = new SchedulerService({ dags: [dag], metadataStore: store, maxRunsPerDagPerLoop: 1 });
  try {
    await scheduler.runOnce();
    const timestamp = new Date();
    for (const [eventId, partitionKey] of [['z', 'b'], ['y', 'a'], ['x', 'a']]) {
      await store.createAssetEvent({ asset: source, timestamp, eventId, partitionKey });
    }
    let previous = new Set();
    for (const expected of ['x', 'y', 'z']) {
      await scheduler.runOnce();
      const runs = await store.listDagRuns(dag.dagId);
      const events = await Promise.all(runs.map((run) => store.getAssetEventsForDagRun(dag.dagId, run.runId)));
      const current = new Set(events.flat().map((event) => event.eventId));
      assert.deepEqual([...current].filter((id) => !previous.has(id)), [expected]);
      previous = current;
    }
  } finally { await scheduler.stop(); await store.close(); }
});
