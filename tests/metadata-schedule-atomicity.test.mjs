import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import {
  asset, createPostgresMetadataStore, createSqliteMetadataStore, CronDataIntervalTimetable,
  DAG, PartitionedAssetTimetable, task,
} from '../dist/index.js';
import { getPartitionedAssetFingerprint } from '../dist/partition-mappers/fingerprint.js';

const timestamp = new Date('2026-01-05T00:00:00Z');
const date = (day) => new Date('2026-01-0' + day + 'T00:00:00Z');
const run = (dagId, runId, overrides = {}) => ({
  dagId, runId, runType: 'scheduled', state: 'queued', queuedAt: timestamp,
  logicalDate: date(1), partitionKey: null, partitionDate: null,
  dataIntervalStart: date(1), dataIntervalEnd: date(2), runAfter: date(2),
  startDate: null, endDate: null, ...overrides,
});
const event = (dagId, runId) => ({ type: 'dag_run_state', dagId, runId, state: 'queued', timestamp });

for (const dialect of ['sqlite', 'postgres']) {
  const createStore = () => dialect === 'sqlite' ? createSqliteMetadataStore(':memory:')
    : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
  const options = { skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL };

  test(`${dialect} commits scheduled runs only for the current cursor and available slots`, options, async () => {
    const store = createStore();
    const dagId = 'cursor_' + randomUUID();
    const timetable = new CronDataIntervalTimetable('@daily');
    const dag = new DAG({ dagId, schedule: timetable, startDate: date(1), isPausedUponCreation: false,
      tasks: [task('work', () => 1)] });
    const definition = dag.toDefinition();
    try {
      await store.saveDagDefinition(definition);
      const cursor = await store.getTimeScheduleCursor(definition, timestamp);
      assert.equal(cursor.evaluatedAt.toISOString(), timestamp.toISOString());
      assert.deepEqual(await store.getTimeScheduleCursor(definition, new Date(+timestamp + 1000)), cursor);
      const create = (item, timeCursor = cursor, previousRunId = null) => store.tryCreateScheduledDagRun(
        item, event(dagId, item.runId), {}, 1, [], timeCursor, undefined, { previousRunId, timetable },
      );
      const first = run(dagId, 'first');
      await assert.rejects(create(first, { ...cursor, versionNumber: 0 }), /cursor or run time/);
      assert.equal(await create(first, { ...cursor, versionNumber: cursor.versionNumber + 1 }), false);
      assert.equal(await create(first, cursor, 'missing'), false);
      assert.equal(await create(first), true);
      assert.equal(await create({ ...first, runId: 'duplicate' }, cursor, 'first'), false);
      const second = run(dagId, 'second', { logicalDate: date(2), runAfter: date(3),
        dataIntervalStart: date(2), dataIntervalEnd: date(3) });
      assert.equal(await create(second, cursor, 'first'), false);
      assert.equal(await store.tryCreateScheduledDagRun(second, event(dagId, second.runId), {}, 1), false);
      await store.setDagSchedulingState(dagId, 'paused');
      assert.equal(await store.getTimeScheduleCursor(definition, timestamp), null);
      assert.equal(await create(second, cursor, 'first'), false);
      assert.equal((await store.listDagRuns(dagId)).length, 1);
    } finally {
      try { await store.deleteDagDefinition(dagId); } finally { await store.close(); }
    }
  });

  test(`${dialect} commits partitioned runs only for matching mappings`, options, async () => {
    const store = createStore();
    const dagId = 'partition_' + randomUUID();
    const data = asset('test://' + dagId);
    const dag = new DAG({ dagId, isPausedUponCreation: false,
      schedule: new PartitionedAssetTimetable({ assets: data }), tasks: [task('work', () => 1)] });
    const definition = dag.toDefinition();
    const fingerprint = getPartitionedAssetFingerprint(definition.timetableDefinition, definition.assetScheduleDefinition);
    const otherFingerprint = '0'.repeat(64);
    try {
      await store.saveDagDefinition(definition);
      const events = [];
      for (const offset of [0, 1000]) {
        events.push(await store.createAssetEvent({ asset: data, partitionKey: 'day', timestamp: new Date(+timestamp + offset) }));
      }
      const mapping = {
        partitionKey: 'day', clauseKey: 'orders', partitionDate: null, runAfter: timestamp, batchAssetEvents: true,
        keyLogs: events.map((item) => ({ eventId: item.eventId, referenceKey: data.uri,
          sourcePartitionKey: 'day', targetPartitionKey: 'day' })),
      };
      assert.equal(await store.preparePartitionedAssetSchedule(dagId, otherFingerprint, timestamp), false);
      assert.equal(await store.preparePartitionedAssetSchedule(dagId, fingerprint, timestamp), true);
      await store.recordPartitionedAssetRunMappings(dagId, [mapping], timestamp, fingerprint);
      const [pending] = await store.listPendingPartitionedAssetRuns(dagId);
      assert.equal(pending.keyLogs.length, 2);
      const item = run(dagId, 'asset_run', { runType: 'asset_triggered', logicalDate: null, partitionKey: 'day',
        dataIntervalStart: null, dataIntervalEnd: null, runAfter: timestamp });
      const create = (id, ids, hash = fingerprint) => store.tryCreatePartitionedAssetDagRun(
        id, item, event(dagId, item.runId), {}, 1, ids, hash,
      );
      await assert.rejects(create(0, [events[0].eventId]), /pending partition/);
      assert.equal(await create(pending.id, [events[0].eventId], otherFingerprint), false);
      assert.equal(await create(pending.id, ['missing']), false);
      assert.equal(await create(pending.id, [events[0].eventId, events[0].eventId]), true);
      assert.equal(await create(pending.id, [events[0].eventId]), false);
      assert.deepEqual((await store.getAssetEventsForDagRun(dagId, item.runId)).map((value) => value.eventId), [events[0].eventId]);
      assert.equal((await store.listDagRuns(dagId)).length, 1);
    } finally {
      try { await store.deleteDagDefinition(dagId); } finally { await store.close(); }
    }
  });
}
