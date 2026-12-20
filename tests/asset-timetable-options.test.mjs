import assert from 'node:assert/strict';
import test from 'node:test';
import {
  asset, assetAlias, CronDataIntervalTimetable, DAG, task, AssetAndTimeSchedule, AssetOrTimeSchedule, AssetTimeSchedule, CronTriggerTimetable,
  IdentityMapper, MonthWindow, PartitionedAssetTimetable, RollupMapper, StartOfDayMapper,
} from '../dist/index.js';

test('asset schedules validate batching and resolve partition dates across references', () => {
  const data = asset('test://data');
  const alias = assetAlias('updates');
  const timetable = new CronTriggerTimetable('@daily');
  assert.equal(new AssetOrTimeSchedule({ timetable, assets: data }).mode, 'or');
  assert.equal(new AssetAndTimeSchedule({ timetable, assets: [data, alias] }).mode, 'and');
  assert.throws(() => new AssetTimeSchedule('invalid', { timetable, assets: data }), /mode/);
  assert.throws(() => new AssetOrTimeSchedule({ timetable: {}, assets: data }), /timetable/);
  assert.throws(() => new PartitionedAssetTimetable(null), /options/);
  assert.throws(() => new PartitionedAssetTimetable({ assets: data, defaultPartitionMapper: {} }), /defaultPartitionMapper/);
  assert.throws(() => new PartitionedAssetTimetable({ assets: data, partitionMapperConfig: { '': new IdentityMapper() } }), /keys/);
  assert.throws(() => new PartitionedAssetTimetable({ assets: data, partitionMapperConfig: { x: {} } }), /invalid/);
  assert.throws(() => new PartitionedAssetTimetable({ assets: data, batchAssetEvents: 'yes' }), /boolean/);
  assert.throws(() => new PartitionedAssetTimetable({ assets: data.and(alias), batchAssetEvents: false }), /batchAssetEvents/);
  const rollup = new RollupMapper({ upstreamMapper: new StartOfDayMapper(), window: new MonthWindow() });
  assert.throws(() => new PartitionedAssetTimetable({ assets: data, defaultPartitionMapper: rollup,
    batchAssetEvents: false }), /batchAssetEvents/);
  const utc = new StartOfDayMapper();
  const eastern = new StartOfDayMapper({ timezone: 'America/New_York' });
  const same = new PartitionedAssetTimetable({ assets: data.and(alias), defaultPartitionMapper: utc });
  assert.equal(same.batchAssetEvents, true);
  assert.equal(same.getPartitionMapper({ type: 'asset_alias', name: 'updates' }), utc);
  assert.equal(same.resolvePartitionDate('2026-01-02').toISOString(), '2026-01-02T00:00:00.000Z');
  assert.equal(same.resolvePartitionDate(null), null);
  const different = new PartitionedAssetTimetable({ assets: data.or(alias), defaultPartitionMapper: utc,
    partitionMapperConfig: { updates: eastern } });
  assert.equal(different.getPartitionMapper({ type: 'asset_alias', name: 'updates' }), eastern);
  assert.equal(different.resolvePartitionDate('2026-01-02'), null);
  const missing = new PartitionedAssetTimetable({ assets: data.or(alias), defaultPartitionMapper: utc,
    partitionMapperConfig: { updates: new IdentityMapper() } });
  assert.equal(missing.resolvePartitionDate('2026-01-02'), null);
  assert.equal(same.inferManualDataInterval(new Date(0)).end.getTime(), 0);
  assert.throws(() => same.inferManualDataInterval(new Date(NaN)), /valid Date/);
  assert.equal(same.nextRunInfo(null, {}), null);
});

test('plain asset and time schedules preserve their configuration', () => {
  const source = asset('test://orders');
  const timetable = new CronDataIntervalTimetable('@daily');
  const dag = new DAG({ dagId: 'plain_schedule', schedule: { mode: 'or', assets: source, timetable },
    tasks: [task('work', () => 1)] });
  assert.equal(dag.assetTimeMode, 'or');
  assert.equal(dag.timetable, timetable);
  assert.equal(dag.assetSchedule, source);
  assert.equal(dag.toDefinition().assetTimeMode, 'or');
});
