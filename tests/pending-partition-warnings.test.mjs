import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import { asset, createPostgresMetadataStore, createSqliteMetadataStore, DAG, PartitionedAssetTimetable, task }
  from '../dist/index.js';

for (const dialect of ['sqlite', 'postgres']) {
  test(`${dialect} tracks and clears warnings for pending partition batches`, {
    skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL,
    timeout: 60_000,
  }, async () => {
    const store = dialect === 'sqlite' ? createSqliteMetadataStore(':memory:')
      : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
    const dagId = 'pending_' + randomUUID();
    const first = asset('test://' + dagId + '/first');
    const second = asset('test://' + dagId + '/second');
    const dag = new DAG({ dagId, isPausedUponCreation: false,
      schedule: new PartitionedAssetTimetable({ assets: first.and(second) }), tasks: [task('work', () => 1)] });
    const created = new Date('2026-01-01T00:00:00Z');
    const now = new Date('2026-01-01T00:01:00Z');
    const warnings = async () => (await store.listDagWarnings({ dagId, warningType: 'asset partition pending' })).items;
    try {
      await store.saveDagDefinition(dag.toDefinition(), created, undefined, undefined, dag.timetable);
      const events = [];
      for (let index = 0; index < 2; index++) {
        events.push(await store.createAssetEvent({ asset: first, partitionKey: 'day',
          timestamp: new Date(created.getTime() + index * 1000) }));
      }
      const mapping = (event) => ({ partitionKey: 'day', clauseKey: 'first', partitionDate: null,
        runAfter: event.timestamp, batchAssetEvents: false, keyLogs: [{ eventId: event.eventId,
          referenceKey: first.uri, sourcePartitionKey: 'day', targetPartitionKey: 'day' }] });
      await store.recordPartitionedAssetRunMappings(dagId, events.map(mapping), created);
      const separate = await store.listPendingPartitionedAssetRuns(dagId);
      assert.equal(separate.length, 2);
      await store.recordPartitionedAssetRunMappings(dagId, events.map(mapping), created);
      for (const pending of separate) {
        await store.db.updateTable('asset_partition_dag_runs')
          .set({ batch_key: JSON.stringify(['day', pending.keyLogs[0].eventId]) })
          .where('id', '=', pending.id).execute();
      }
      await store.mergePendingPartitionBatches(dagId, 1);
      const pending = await store.listPendingPartitionedAssetRuns(dagId, 1);
      assert.equal(pending.length, 1);
      assert.equal(pending[0].keyLogs.length, 2);
      assert.equal((await store.listPendingPartitionedAssetRuns(dagId, 1, pending[0])).length, 0);
      await store.refreshPendingPartitionedDagWarnings({ [dagId]: 10 }, now);
      const initial = await warnings();
      assert.equal(initial.length, 1);
      assert.match(initial[0].message, /1 pending partitioned Dag runs/);
      await store.refreshPendingPartitionedDagWarnings({ [dagId]: 10 }, now, []);
      await store.refreshPendingPartitionedDagWarnings({ [dagId]: 10 }, now, [dagId]);
      assert.equal((await warnings())[0].timestamp.getTime(), initial[0].timestamp.getTime());
      await store.refreshPendingPartitionedDagWarnings({ [dagId]: 120 }, now);
      assert.deepEqual(await warnings(), []);
      await store.refreshPendingPartitionedDagWarnings({ [dagId]: 10 }, now);
      await store.setDagSchedulingState(dagId, 'paused');
      await store.refreshPendingPartitionedDagWarnings({ [dagId]: 10 }, now);
      assert.deepEqual(await warnings(), []);
      await assert.rejects(store.refreshPendingPartitionedDagWarnings({ [dagId]: 0 }, now), TypeError);
      await assert.rejects(store.refreshPendingPartitionedDagWarnings({}, new Date(NaN)), TypeError);
      await assert.rejects(store.refreshPendingPartitionedDagWarnings({}, now, [42]), TypeError);
      await assert.rejects(store.listPendingPartitionedAssetRuns(dagId, 0), RangeError);
      await assert.rejects(store.listPendingPartitionedAssetRuns(dagId, 1, { id: 0, runAfter: now }), TypeError);
      await assert.rejects(store.preparePartitionedAssetSchedule(dagId, 'invalid', now), TypeError);
    } finally {
      try { await store.deleteDagDefinition(dagId); } finally { await store.close(); }
    }
  });
}
