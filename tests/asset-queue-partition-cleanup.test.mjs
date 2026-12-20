import assert from 'node:assert/strict';
import test from 'node:test';
import { asset, assetAlias, createSqliteMetadataStore, DAG, PartitionedAssetTimetable, task } from '../dist/index.js';

test('deleting queued events updates or removes pending partition batches', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const first = asset('test://first');
  const second = asset('test://second');
  const alias = assetAlias('updates');
  const dag = new DAG({ dagId: 'partition_queue', isPausedUponCreation: false,
    schedule: new PartitionedAssetTimetable({ assets: first.or(alias) }), tasks: [task('work', () => 1)] });
  const date = new Date('2026-01-01T00:00:00Z');
  try {
    await store.saveDagDefinition(dag.toDefinition(), date, undefined, undefined, dag.timetable);
    const events = [
      await store.createAssetEvent({ asset: first, partitionKey: 'day', timestamp: date }),
      await store.createAssetEvent({ asset: second, aliases: ['updates'], partitionKey: 'day',
        timestamp: new Date(+date + 1000) }),
    ];
    const refs = [{ type: 'asset', uri: first.uri }, { type: 'asset_alias', name: alias.name }];
    assert.deepEqual((await store.listPartitionedAssetCandidateEvents(dag.dagId, refs)).map((event) => event.eventId),
      events.map((event) => event.eventId));
    assert.deepEqual((await store.listAssetEvents([first.uri, first.uri])).map((event) => event.eventId), [events[0].eventId]);
    assert.deepEqual((await store.listAssetEventsForAliases(['updates', 'updates'])).map((event) => event.eventId), [events[1].eventId]);
    assert.deepEqual(await store.listAssetEvents([]), []);
    assert.deepEqual(await store.listPartitionedAssetCandidateEvents(dag.dagId, []), []);

    await store.recordPartitionedAssetRunMappings(dag.dagId, [{
      partitionKey: 'day', clauseKey: 'orders', partitionDate: null, runAfter: date, batchAssetEvents: true,
      keyLogs: events.map((event) => ({ eventId: event.eventId, referenceKey: event.asset.uri,
        sourcePartitionKey: 'day', targetPartitionKey: 'day' })),
    }], date);
    const [pending] = await store.listPendingPartitionedAssetRuns(dag.dagId);
    assert.equal(pending.keyLogs.length, 2);
    const secondId = (await store.getAssetRecordByUri(second.uri)).assetId;
    assert.equal(await store.deleteQueuedAssetEvents({ dagId: dag.dagId, assetId: secondId }), 1);
    const [remaining] = await store.listPendingPartitionedAssetRuns(dag.dagId);
    assert.deepEqual(remaining.keyLogs.map((log) => log.eventId), [events[0].eventId]);
    assert.equal(+remaining.runAfter, +date);
    assert.equal(await store.deleteQueuedAssetEvents({ dagId: dag.dagId }), 1);
    assert.deepEqual(await store.listPendingPartitionedAssetRuns(dag.dagId), []);
    assert.equal((await store.listAssetEventRecords()).totalEntries, 2);
  } finally { await store.close(); }
});
