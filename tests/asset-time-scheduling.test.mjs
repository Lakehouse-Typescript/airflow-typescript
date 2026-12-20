import assert from 'node:assert/strict';
import test from 'node:test';
import {
  asset, AssetAndTimeSchedule, createSqliteMetadataStore, CronDataIntervalTimetable, DAG, LocalExecutor, PartitionedAssetTimetable, SchedulerService, task,
} from '../dist/index.js';

for (const catchup of [false, true]) {
  test(`asset and time scheduling consumes ${catchup ? 'historical and queued' : 'queued'} events`, async () => {
    const store = createSqliteMetadataStore(':memory:');
    const source = asset('test://orders');
    const dag = new DAG({ dagId: 'asset_time', isPausedUponCreation: false, catchup, batchAssetEvents: true,
      startDate: new Date('2026-01-01T00:00:00Z'), tasks: [task('work', () => 'done')],
      schedule: new AssetAndTimeSchedule({ assets: source, timetable: new CronDataIntervalTimetable('@daily') }) });
    const scheduler = new SchedulerService({ dags: [dag], metadataStore: store });
    const now = new Date('2026-01-03T12:00:00Z');
    try {
      await store.registerAssets([source.toDefinition()]);
      const historical = await store.createAssetEvent({ asset: source, timestamp: new Date('2026-01-01T01:00:00Z') });
      await scheduler.runOnce(now);
      assert.deepEqual(await store.listDagRuns(dag.dagId), []);
      const queued = await store.createAssetEvent({ asset: source, timestamp: new Date('2026-01-01T02:00:00Z') });
      await scheduler.runOnce(now);
      await scheduler.stop();
      const runs = await store.listDagRuns(dag.dagId);
      assert.equal(runs.length, 1);
      assert.equal(runs[0].runType, 'scheduled');
      const events = await store.getAssetEventsForDagRun(dag.dagId, runs[0].runId);
      assert.deepEqual(events.map((event) => event.eventId).sort(),
        (catchup ? [historical.eventId, queued.eventId] : [queued.eventId]).sort());
      assert.deepEqual(await store.listUnconsumedAssetEvents(dag.dagId, [{ type: 'asset', uri: source.uri }]), []);
    } finally { await scheduler.stop(); await store.close(); }
  });
}

for (const partitioned of [false, true]) {
  test(`asset events wait for a free DAG run slot (partitioned: ${partitioned})`, { timeout: 15_000 }, async () => {
    const store = createSqliteMetadataStore(':memory:');
    const source = asset('test://capacity');
    let started, release, calls = 0, running;
    const ready = new Promise(resolve => { started = resolve; });
    const gate = new Promise(resolve => { release = resolve; });
    const dag = new DAG({ dagId: 'asset_capacity', isPausedUponCreation: false, maxActiveRuns: 1,
      schedule: partitioned ? new PartitionedAssetTimetable({ assets: source }) : source,
      tasks: [task('work', async () => { if (++calls === 1) { started(); await gate; } return calls; })] });
    const scheduler = new SchedulerService({ dags: [dag], metadataStore: store });
    try {
      await scheduler.runOnce();
      running = new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'manual' });
      await ready;
      const event = await store.createAssetEvent({ asset: source, ...(partitioned ? { partitionKey: 'day' } : {}) });
      await scheduler.runOnce();
      assert.deepEqual((await store.listDagRuns(dag.dagId)).map(run => run.runId), ['manual']);
      release();
      await running;
      await scheduler.runOnce();
      await scheduler.stop();
      const runs = await store.listDagRuns(dag.dagId);
      assert.equal(runs.length, 2);
      const triggered = runs.find(run => run.runType === 'asset_triggered');
      assert.equal(triggered.state, 'success');
      assert.deepEqual((await store.getAssetEventsForDagRun(dag.dagId, triggered.runId)).map(item => item.eventId), [event.eventId]);
    } finally {
      release();
      await running?.catch(() => {});
      await scheduler.stop();
      await store.close();
    }
  });
}
