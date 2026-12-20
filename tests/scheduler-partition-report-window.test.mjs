import assert from 'node:assert/strict';
import test from 'node:test';
import {
  asset, createSqliteMetadataStore, DAG, PartitionedAssetTimetable, registerPartitionMapper, SchedulerService, task,
} from '../dist/index.js';

test('partition mapping errors are deduplicated until the oldest report is evicted', { timeout: 60_000 }, async () => {
  class BrokenMapper {
    type = 'example.broken-window.v1';
    serialize() { return {}; }
    mapPartitionKey() { throw new Error('Mapping unavailable'); }
  }
  registerPartitionMapper('example.broken-window.v1', () => new BrokenMapper());
  const store = createSqliteMetadataStore(':memory:');
  const source = asset('test://report-window');
  const dag = new DAG({ dagId: 'report_window', isPausedUponCreation: false,
    schedule: new PartitionedAssetTimetable({ assets: source, defaultPartitionMapper: new BrokenMapper() }),
    tasks: [task('work', () => 1)] });
  const errors = [];
  const scheduler = new SchedulerService({ dags: [dag], metadataStore: store, onError: (error) => errors.push(error.message) });
  const candidates = store.listPartitionedAssetCandidateEvents;
  try {
    await scheduler.runOnce();
    const event = await store.createAssetEvent({ asset: source, partitionKey: 'invalid' });
    const events = Array.from({ length: 10_001 }, (_, index) => ({ ...event, eventId: 'event_' + index }));
    let selected = events;
    store.listPartitionedAssetCandidateEvents = async () => selected;
    await scheduler.runOnce();
    assert.equal(errors.length, events.length);
    selected = [events.at(-1)];
    await scheduler.runOnce();
    assert.equal(errors.length, events.length);
    selected = [events[0]];
    await scheduler.runOnce();
    assert.equal(errors.length, events.length + 1);
    assert.match(errors.at(-1), /event_0.*Mapping unavailable/);
  } finally {
    store.listPartitionedAssetCandidateEvents = candidates;
    await scheduler.stop();
    await store.close();
  }
});
