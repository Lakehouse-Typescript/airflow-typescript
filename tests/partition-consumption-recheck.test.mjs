import assert from 'node:assert/strict';
import test from 'node:test';
import { asset, createSqliteMetadataStore, DAG, PartitionedAssetTimetable, task } from '../dist/index.js';
import { getPartitionedAssetFingerprint } from '../dist/partition-mappers/fingerprint.js';

test('stale partition batches remove consumed events and retain remaining events', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const data = asset('test://partition-recheck');
  const dag = new DAG({ dagId: 'partition_recheck', isPausedUponCreation: false,
    schedule: new PartitionedAssetTimetable({ assets: data }), tasks: [task('work', () => 1)] });
  const now = new Date('2026-01-01T00:00:00Z');
  try {
    await store.saveDagDefinition(dag.toDefinition(), now, undefined, undefined, dag.timetable);
    const events = [];
    for (let i = 0; i < 2; i++) {
      events.push(await store.createAssetEvent({ asset: data, partitionKey: 'day', timestamp: new Date(+now + i * 1000) }));
    }
    const mapping = (event) => ({ partitionKey: 'day', clauseKey: 'orders', partitionDate: null,
      runAfter: event.timestamp, batchAssetEvents: false, keyLogs: [{ eventId: event.eventId, referenceKey: data.uri,
        sourcePartitionKey: 'day', targetPartitionKey: 'day' }] });
    await store.recordPartitionedAssetRunMappings(dag.dagId, events.map(mapping), now);
    const pending = await store.listPendingPartitionedAssetRuns(dag.dagId);
    const first = pending.find((row) => row.keyLogs[0].eventId === events[0].eventId);
    const second = pending.find((row) => row.keyLogs[0].eventId === events[1].eventId);
    const create = (id, runId) => store.tryCreatePartitionedAssetDagRun(id, {
      dagId: dag.dagId, runId, runType: 'asset_triggered', state: 'queued', queuedAt: now,
      logicalDate: null, partitionKey: 'day', partitionDate: null, dataIntervalStart: null, dataIntervalEnd: null,
      runAfter: now, startDate: null, endDate: null,
    }, { type: 'dag_run_state', dagId: dag.dagId, runId, state: 'queued', timestamp: now }, {}, 10, [events[0].eventId]);
    assert.equal(await create(first.id, 'first'), true);

    const oldRun = await store.db.selectFrom('asset_partition_dag_runs').selectAll()
      .where('id', '=', first.id).executeTakeFirstOrThrow();
    const { id: ignoredId, ...legacyRun } = oldRun;
    const duplicate = await store.db.insertInto('asset_partition_dag_runs')
      .values({ ...legacyRun, created_dag_run_id: null, batch_key: 'legacy-duplicate' })
      .returning('id').executeTakeFirstOrThrow();
    const oldLog = await store.db.selectFrom('asset_partition_key_logs').selectAll()
      .where('partition_dag_run_id', '=', first.id).executeTakeFirstOrThrow();
    const consumedLegacy = await store.db.insertInto('asset_partition_dag_runs')
      .values({ ...legacyRun, created_dag_run_id: null, batch_key: JSON.stringify(['day', 'legacy-consumed']) })
      .returning('id').executeTakeFirstOrThrow();
    await store.db.insertInto('asset_partition_key_logs')
      .values({ ...oldLog, partition_dag_run_id: consumedLegacy.id }).execute();
    await store.mergePendingPartitionBatches(dag.dagId, 1);
    assert.equal(await store.db.selectFrom('asset_partition_dag_runs').select('id')
      .where('id', '=', consumedLegacy.id).executeTakeFirst(), undefined);
    assert.equal(await store.db.selectFrom('asset_partition_key_logs').select('event_id')
      .where('partition_dag_run_id', '=', consumedLegacy.id).executeTakeFirst(), undefined);
    await store.db.insertInto('asset_partition_key_logs').values([
      { ...oldLog, partition_dag_run_id: duplicate.id },
      { ...oldLog, partition_dag_run_id: second.id },
    ]).execute();
    assert.equal(await create(duplicate.id, 'duplicate'), false);
    assert.equal(await create(second.id, 'mixed'), false);
    const remaining = await store.listPendingPartitionedAssetRuns(dag.dagId);
    assert.equal(remaining.length, 1);
    assert.equal(remaining[0].id, second.id);
    assert.deepEqual(remaining[0].keyLogs.map((log) => log.eventId), [events[1].eventId]);
    assert.equal(remaining[0].runAfter.toISOString(), events[1].timestamp.toISOString());
    assert.equal((await store.listDagRuns(dag.dagId)).length, 1);
  } finally { await store.close(); }
});

test('partition runs recheck scheduling, capacity, mappings and run identity before consuming events', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const data = asset('test://partition-claim');
  const dag = new DAG({ dagId: 'partition_claim', isPausedUponCreation: false,
    schedule: new PartitionedAssetTimetable({ assets: data }), tasks: [task('work', () => 1)] });
  const now = new Date();
  const definition = dag.toDefinition();
  const fingerprint = getPartitionedAssetFingerprint(definition.timetableDefinition, definition.assetScheduleDefinition);
  try {
    await store.saveDagDefinition(definition, now, undefined, undefined, dag.timetable);
    const events = [];
    for (const partitionKey of ['first', 'second']) {
      events.push(await store.createAssetEvent({ asset: data, partitionKey, timestamp: now }));
    }
    await store.recordPartitionedAssetRunMappings(dag.dagId, events.map((event) => ({
      partitionKey: event.partitionKey, clauseKey: data.uri, partitionDate: null, runAfter: now,
      batchAssetEvents: false, keyLogs: [{ eventId: event.eventId, referenceKey: data.uri,
        sourcePartitionKey: event.partitionKey, targetPartitionKey: event.partitionKey }],
    })), now, fingerprint);
    const pending = await store.listPendingPartitionedAssetRuns(dag.dagId);
    const [first, second] = ['first', 'second'].map((key) => pending.find((row) => row.partitionKey === key));
    const create = (row, runId, options = {}) => {
      const run = { dagId: dag.dagId, runId, runType: 'asset_triggered', state: 'queued', queuedAt: now,
        logicalDate: null, partitionKey: row.partitionKey, partitionDate: null,
        dataIntervalStart: null, dataIntervalEnd: null, runAfter: now, startDate: null, endDate: null };
      return store.tryCreatePartitionedAssetDagRun(row.id, run,
        { type: 'dag_run_state', dagId: dag.dagId, runId, state: 'queued', timestamp: now },
        {}, options.limit ?? 10, options.events ?? row.keyLogs.map((log) => log.eventId),
        options.fingerprint ?? fingerprint);
    };
    assert.equal(await create(first, 'first', { fingerprint: 'stale' }), false);
    assert.equal(await create(first, 'first', { events: [events[1].eventId] }), false);
    await store.setDagSchedulingState(dag.dagId, 'paused');
    assert.equal(await create(first, 'first'), false);
    await store.setDagSchedulingState(dag.dagId, 'active');
    assert.equal(await create(first, 'first'), true);
    assert.equal(await create(first, 'again'), false);
    assert.equal(await create(second, 'second', { limit: 1 }), false);
    assert.equal(await create(second, 'first'), false);
    assert.equal((await store.listPendingPartitionedAssetRuns(dag.dagId)).length, 1);
    assert.equal(await create(second, 'second'), true);
    assert.deepEqual((await store.listDagRuns(dag.dagId)).map((run) => run.runId).sort(), ['first', 'second']);
  } finally { await store.close(); }
});
