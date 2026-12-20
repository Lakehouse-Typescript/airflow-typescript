import assert from 'node:assert/strict';
import test from 'node:test';
import {
  asset, createSqliteMetadataStore, DAG, FixedKeyMapper, MinimumCount, MonthWindow, PartitionedAssetTimetable,
  registerPartitionMapper, RollupMapper, SchedulerService, SegmentWindow, StartOfDayMapper, task,
} from '../dist/index.js';

test('partition scheduling reports mapping and readiness errors once and still processes valid events', {
  timeout: 120_000,
}, async () => {
  const store = createSqliteMetadataStore(':memory:');
  const daily = asset('test://daily');
  const monthly = asset('test://monthly');
  const makeDag = (dagId, schedule) => new DAG({ dagId, schedule, isPausedUponCreation: false,
    tasks: [task('work', ({ partitionKey }) => partitionKey)] });
  const dags = [
    makeDag('daily', new PartitionedAssetTimetable({ assets: daily, defaultPartitionMapper: new StartOfDayMapper() })),
    makeDag('monthly', new PartitionedAssetTimetable({ assets: monthly, defaultPartitionMapper: new RollupMapper({
      upstreamMapper: new StartOfDayMapper({ inputFormat: '%Y-%m-%d' }), window: new MonthWindow(),
      waitPolicy: new MinimumCount(32),
    }) })),
  ];
  const errors = [];
  const scheduler = new SchedulerService({ dags, metadataStore: store,
    onError: (error, dagId) => errors.push({ message: error.message, dagId }) });
  try {
    await scheduler.runOnce();
    await store.createAssetEvent({ asset: daily, partitionKey: 'invalid' });
    await store.createAssetEvent({ asset: monthly, partitionKey: '2026-01-01' });
    await scheduler.runOnce();
    assert.ok(errors.some((error) => error.dagId === 'daily' && /Could not map/.test(error.message)));
    assert.ok(errors.some((error) => error.dagId === 'monthly' && /cannot evaluate/.test(error.message)));
    const reported = errors.length;
    await scheduler.runOnce();
    assert.equal(errors.length, reported);
    await store.createAssetEvent({ asset: daily, partitionKey: '2026-01-02T12:00:00' });
    await scheduler.runOnce();
    await scheduler.stop();
    const runs = await store.listDagRuns('daily');
    assert.equal(runs.length, 1);
    assert.equal(runs[0].partitionKey, '2026-01-02');
    assert.equal(runs[0].state, 'success');
    assert.deepEqual(await store.listDagRuns('monthly'), []);
  } finally { await scheduler.stop(); await store.close(); }
});

test('partition scheduling reports invalid custom mappings and continues with valid events', async () => {
  class Mapping {
    type = 'example.validation.v1';
    serialize() { return {}; }
    mapPartitionKey(key) {
      if (key === 'not-array') return null;
      if (key === 'empty') return [];
      if (key === 'not-mapping') return [null];
      if (key === 'bad-date') return [{ partitionKey: key, upstreamPartitionKeys: [key], partitionDate: new Date(NaN) }];
      if (key === 'bad-upstream') return [{ partitionKey: key, upstreamPartitionKeys: [''], partitionDate: null }];
      return [{ partitionKey: key, upstreamPartitionKeys: [key], partitionDate: null }];
    }
  }
  registerPartitionMapper('example.validation.v1', () => new Mapping());
  const store = createSqliteMetadataStore(':memory:');
  const source = asset('test://mapping-validation');
  const dag = new DAG({ dagId: 'mapping_validation', isPausedUponCreation: false,
    schedule: new PartitionedAssetTimetable({ assets: source, defaultPartitionMapper: new Mapping() }),
    tasks: [task('work', ({ partitionKey }) => partitionKey)] });
  const errors = [];
  const scheduler = new SchedulerService({ dags: [dag], metadataStore: store,
    onError: (error) => errors.push(error.message) });
  try {
    await scheduler.runOnce();
    for (const key of ['not-array', 'not-mapping', 'bad-date', 'bad-upstream', 'empty', 'valid']) {
      await store.createAssetEvent({ asset: source, partitionKey: key });
    }
    await scheduler.runOnce();
    const count = errors.length;
    assert.equal(count, 4);
    assert.ok(errors.some((error) => /must return an array/.test(error)));
    assert.ok(errors.some((error) => /invalid upstream key/.test(error)));
    assert.equal(errors.filter((error) => /invalid mapping/.test(error)).length, 2);
    await scheduler.runOnce();
    assert.equal(errors.length, count);
    await scheduler.stop();
    const runs = await store.listDagRuns(dag.dagId);
    assert.deepEqual(runs.map((run) => [run.partitionKey, run.state]), [['valid', 'success']]);
  } finally { await scheduler.stop(); await store.close(); }
});

test('partition warning checks report missing DAGs and recover from metadata failures', async (t) => {
  const key = 'AIRFLOW__SCHEDULER__PENDING_PARTITIONED_DAG_RUN_TIMEOUT';
  const previous = process.env[key];
  const store = createSqliteMetadataStore(':memory:');
  const errors = [], warnings = [];
  const dag = new DAG({ dagId: 'registered', isPausedUponCreation: false, tasks: [task('work', () => 1)] });
  const scheduler = new SchedulerService({ dags: [dag], metadataStore: store, onError: (error) => errors.push(error.message) });
  const list = store.listUnregisteredDagIds.bind(store);
  t.mock.method(console, 'warn', (message) => warnings.push(message));
  const now = new Date();
  try {
    process.env[key] = JSON.stringify({ missing: 30 });
    store.listUnregisteredDagIds = async () => { throw new Error('Warning metadata unavailable'); };
    await scheduler.runOnce(now);
    assert.deepEqual(errors, ['Warning metadata unavailable']);
    store.listUnregisteredDagIds = list;
    await scheduler.runOnce(new Date(+now + 60_000));
    assert.deepEqual(warnings, ['No registered DAG matches pending partition timeout entries: missing']);
    assert.deepEqual(errors, ['Warning metadata unavailable']);
  } finally {
    store.listUnregisteredDagIds = list;
    if (previous === undefined) delete process.env[key];
    else process.env[key] = previous;
    await scheduler.stop();
    await store.close();
  }
});

test('a rollup retries readiness after a mapper failure', { timeout: 30_000 }, async () => {
  const store = createSqliteMetadataStore(':memory:');
  let failure = new Error('Calendar unavailable');
  class TemporaryRollup extends RollupMapper {
    evaluateReadiness(...args) {
      if (failure !== null) throw failure;
      return super.evaluateReadiness(...args);
    }
  }
  const source = asset('test://rollup-recovery');
  const dag = new DAG({ dagId: 'rollup_recovery', isPausedUponCreation: false, tasks: [task('work', () => 1)],
    schedule: new PartitionedAssetTimetable({ assets: source, defaultPartitionMapper: new TemporaryRollup({
      upstreamMapper: new FixedKeyMapper('all'), window: new SegmentWindow(['one', 'two']),
    }) }) });
  const errors = [];
  const scheduler = new SchedulerService({ dags: [dag], metadataStore: store,
    onError: (error) => errors.push(error.message) });
  try {
    await scheduler.runOnce();
    for (const partitionKey of ['one', 'two']) await store.createAssetEvent({ asset: source, partitionKey });
    for (const problem of [failure, 'Calendar offline']) {
      failure = problem;
      await scheduler.runOnce();
      const reported = errors.length;
      await scheduler.runOnce();
      assert.equal(errors.length, reported);
      assert.match(errors.at(-1), new RegExp(String(problem instanceof Error ? problem.message : problem)));
      assert.deepEqual(await store.listDagRuns(dag.dagId), []);
    }
    failure = null;
    await scheduler.runOnce();
    await scheduler.stop();
    assert.deepEqual((await store.listDagRuns(dag.dagId)).map(({ partitionKey, state }) => [partitionKey, state]),
      [['all', 'success']]);
  } finally {
    await scheduler.stop();
    await store.close();
  }
});
