import assert from 'node:assert/strict';
import test from 'node:test';
import { createSqliteMetadataStore, CronPartitionTimetable, DAG, Param, registerTimetable, task } from '../dist/index.js';
import {
  createAssetMaterializationDagRun, createManualDagRun, ManualDagRunError,
} from '../dist/manual-dag-run-service.js';
import { resolveDagRunTriggeredBy } from '../dist/dag-run-types.js';

test('DAG run trigger sources use defaults and validate explicit values', () => {
  for (const [type, source] of [
    ['scheduled', 'timetable'], ['operator_triggered', 'operator'], ['asset_triggered', 'asset'],
    ['backfill', 'backfill'], ['manual', null],
  ]) assert.equal(resolveDagRunTriggeredBy(type, undefined), source);
  assert.equal(resolveDagRunTriggeredBy('scheduled', 'cli'), 'cli');
  assert.throws(() => resolveDagRunTriggeredBy('manual', 'unknown'), /triggered_by/);
});

test('manual and materialized runs validate dates, versions and configuration', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const dag = new DAG({ dagId: 'manual', params: { count: new Param(1, { type: 'integer', minimum: 1 }) },
    tasks: [task('work', () => 1)] });
  const partitioned = new DAG({ dagId: 'partitioned', schedule: new CronPartitionTimetable('@daily'),
    tasks: [task('work', () => 1)] });
  const date = new Date('2026-01-02T00:00:00Z');
  const base = { dagId: 'manual', runId: 'run', logicalDate: date, triggeredBy: 'rest_api' };
  const rejected = (fn, request, code, message) => assert.rejects(fn(store, request), (error) =>
    error instanceof ManualDagRunError && error.statusCode === code && message.test(error.message));
  try {
    await store.saveDagDefinition(dag.toDefinition());
    await store.saveDagDefinition(partitioned.toDefinition(), new Date(), undefined, undefined, partitioned.timetable);
    await rejected(createManualDagRun, { ...base, dagId: 'missing' }, 404, /not found/);
    await rejected(createManualDagRun, { ...base, bundleVersion: 'a'.repeat(64) }, 400, /versioning/);
    await rejected(createManualDagRun, { ...base, logicalDate: new Date(NaN) }, 400, /logical_date/);
    await rejected(createManualDagRun, { ...base, dataIntervalStart: date }, 400, /together/);
    await rejected(createManualDagRun, { ...base, dataIntervalStart: date, dataIntervalEnd: new Date(0) }, 400, /at or after/);
    await rejected(createAssetMaterializationDagRun, { ...base, logicalDate: null,
      dataIntervalStart: date, dataIntervalEnd: date }, 400, /without a logical date/);
    await rejected(createManualDagRun, { ...base, partitionKey: '2026-01-02' }, 400, /partitioned/);
    await rejected(createManualDagRun, { ...base, runId: 'scheduled__reserved' }, 400, /reserved/);
    await rejected(createManualDagRun, { ...base, note: 'x'.repeat(1001) }, 400, /note/);
    await rejected(createManualDagRun, { ...base, conf: [] }, 400, /object/);
    await rejected(createManualDagRun, { ...base, conf: { nested: [{ __type: 'reserved' }] } }, 422, /reserved/);
    await rejected(createManualDagRun, { ...base, conf: { count: 0 } }, 400, /count/);
    const created = await createManualDagRun(store, { ...base, conf: { count: 2 }, note: 'Start', triggeredBy: 'cli' });
    assert.equal(created.record.conf.count, 2);
    assert.equal(created.record.note, 'Start');
    await rejected(createManualDagRun, base, 409, /already exists/);
    const materialized = await createAssetMaterializationDagRun(store, { ...base, dagId: 'partitioned',
      runId: 'asset_materialization__test', partitionKey: '2026-01-02T00:00:00' });
    assert.equal(materialized.record.dagRun.partitionDate.toISOString(), date.toISOString());
  } finally { await store.close(); }
});

test('manual runs resolve published bundle versions and report missing records', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const dag = new DAG({ dagId: 'versioned_manual', tasks: [task('work', () => 1)] });
  const bundleName = 'source';
  const first = 'a'.repeat(64);
  const second = 'b'.repeat(64);
  const getVersion = store.getDagVersion.bind(store);
  const getRun = store.getDagRunRecord.bind(store);
  const request = { dagId: dag.dagId, logicalDate: null, triggeredBy: 'cli' };
  try {
    for (const bundleVersion of [first, second]) {
      await store.saveDagDefinition(dag.toDefinition(), new Date(), {
        root: '/virtual', file: '/virtual/dag.mjs', bundleName, bundleVersion,
      }, { bundleName, bundleVersion, archive: 'archive-' + bundleVersion });
    }
    const created = await createManualDagRun(store, { ...request, runId: 'pinned', bundleVersion: first });
    assert.equal(created.record.dagRun.bundleVersion, first);
    await assert.rejects(createManualDagRun(store, { ...request, runId: 'unknown', bundleVersion: 'c'.repeat(64) }),
      (error) => error instanceof ManualDagRunError && error.statusCode === 404 && /bundle_version/.test(error.message));
    store.getDagVersion = async () => null;
    await assert.rejects(createManualDagRun(store, { ...request, runId: 'unavailable' }),
      (error) => error instanceof ManualDagRunError && error.statusCode === 409 && /current DAG version/.test(error.message));
    store.getDagVersion = getVersion;
    store.getDagRunRecord = async () => null;
    await assert.rejects(createManualDagRun(store, { ...request, runId: 'missing_record' }),
      (error) => error instanceof ManualDagRunError && error.statusCode === 404 && /created DAG run/.test(error.message));
    assert.ok(await getRun(dag.dagId, 'missing_record'));
  } finally {
    store.getDagVersion = getVersion;
    store.getDagRunRecord = getRun;
    await store.close();
  }
});

test('manual run user names respect the character limit', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const dag = new DAG({ dagId: 'user_names', tasks: [task('work', () => 1)] });
  const request = { dagId: dag.dagId, logicalDate: null, triggeredBy: 'cli' };
  try {
    await store.saveDagDefinition(dag.toDefinition());
    const name = '😀'.repeat(512);
    const created = await createManualDagRun(store, { ...request, runId: 'valid', triggeringUserName: name });
    assert.equal(created.record.dagRun.triggeringUserName, name);
    for (const triggeringUserName of [name + 'x', 42]) {
      await assert.rejects(createManualDagRun(store, { ...request, runId: 'invalid', triggeringUserName }),
        /triggering user name/);
    }
    assert.equal(await store.getDagRun(dag.dagId, 'invalid'), null);
  } finally { await store.close(); }
});

test('manual runs distinguish invalid custom timetable inputs from unexpected failures', async () => {
  const store = createSqliteMetadataStore(':memory:');
  let failure;
  const timetable = {
    timetableType: 'example.manual-errors.v1', description: 'Manual error contract',
    periodic: false, partitioned: true, serialize: () => ({}), nextRunInfo: () => null,
    inferManualDataInterval() { throw failure; },
    resolvePartitionDate() { throw failure; },
  };
  registerTimetable(timetable.timetableType, () => timetable);
  const dag = new DAG({ dagId: 'custom_manual_errors', schedule: timetable, tasks: [task('work', () => 1)] });
  const request = { dagId: dag.dagId, runId: 'run', logicalDate: new Date('2026-01-01T00:00:00Z'), triggeredBy: 'cli' };
  try {
    await store.saveDagDefinition(dag.toDefinition());
    for (const options of [{}, { logicalDate: null, partitionKey: '2026-01-01' }]) {
      failure = new RangeError('Invalid timetable date');
      await assert.rejects(createManualDagRun(store, { ...request, ...options }), (error) =>
        error instanceof ManualDagRunError && error.statusCode === 400 && error.message === failure.message);
      failure = new Error('Timetable unavailable');
      await assert.rejects(createManualDagRun(store, { ...request, ...options }), (error) => error === failure);
    }
    assert.equal(await store.getDagRun(dag.dagId, request.runId), null);
  } finally { await store.close(); }
});
