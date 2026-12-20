import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import {
  asset, createPostgresMetadataStore, createSqliteMetadataStore, DAG, PartitionedAssetTimetable, task,
} from '../dist/index.js';
import { getPartitionedAssetFingerprint } from '../dist/partition-mappers/fingerprint.js';

for (const dialect of ['sqlite', 'postgres']) {
  test(`${dialect} requeues pending events still consumed after a partition schedule changes`, {
    skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL,
  }, async () => {
    const store = dialect === 'sqlite' ? createSqliteMetadataStore(':memory:')
      : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
    const dagId = 'refresh_' + randomUUID();
    const [first, removed, added] = ['first', 'removed', 'added'].map((name) => asset(`test://${dagId}/${name}`));
    const makeDag = (assets) => new DAG({ dagId, isPausedUponCreation: false,
      schedule: new PartitionedAssetTimetable({ assets }), tasks: [task('work', () => 1)] });
    const fingerprint = (dag) => {
      const definition = dag.toDefinition();
      return getPartitionedAssetFingerprint(definition.timetableDefinition, definition.assetScheduleDefinition);
    };
    const save = (dag) => store.saveDagDefinition(dag.toDefinition(), new Date(), undefined, undefined, dag.timetable);
    const original = makeDag(first.and(removed));
    const updated = makeDag(first.and(added));
    try {
      await save(original);
      const events = [];
      for (const item of [first, removed]) {
        events.push(await store.createAssetEvent({ asset: item, partitionKey: 'day', timestamp: new Date(Date.now() + 60_000) }));
      }
      const now = new Date();
      const mappings = [{
        partitionKey: 'day', clauseKey: 'both', partitionDate: null, runAfter: now, batchAssetEvents: true,
        keyLogs: events.map((event) => ({ eventId: event.eventId, referenceKey: event.asset.uri,
          sourcePartitionKey: 'day', targetPartitionKey: 'day' })),
      }];
      await store.recordPartitionedAssetRunMappings(dagId, mappings, now, 'stale');
      assert.deepEqual(await store.listPendingPartitionedAssetRuns(dagId), []);
      await store.recordPartitionedAssetRunMappings(dagId, mappings, now, fingerprint(original));
      assert.equal((await store.listPendingPartitionedAssetRuns(dagId))[0].keyLogs.length, 2);
      await store.db.deleteFrom('asset_dag_run_queue').where('target_dag_id', '=', dagId).execute();
      await save(updated);
      assert.notEqual(fingerprint(original), fingerprint(updated));
      assert.equal(await store.preparePartitionedAssetSchedule(dagId, fingerprint(original), now), false);
      assert.equal(await store.preparePartitionedAssetSchedule(dagId, fingerprint(updated), now), true);
      assert.deepEqual(await store.listPendingPartitionedAssetRuns(dagId), []);
      const queued = await store.db.selectFrom('asset_dag_run_queue').select('asset_event_id')
        .where('target_dag_id', '=', dagId).execute();
      assert.deepEqual(queued.map((row) => row.asset_event_id), [events[0].eventId]);
    } finally {
      try { await store.deleteDagDefinition(dagId); } finally { await store.close(); }
    }
  });
}
