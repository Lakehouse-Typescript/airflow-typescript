import assert from 'node:assert/strict';
import test from 'node:test';
import {
  asset, assetAlias, DAG, DeltaDataIntervalTimetable, DeltaTriggerTimetable, IdentityMapper, PartitionedAssetTimetable,
  planBackfillRuns, StartOfDayMapper, task,
} from '../dist/index.js';
import { deserializeDAGDefinition } from '../dist/dag-serialization.js';

const schedules = [
  new DeltaTriggerTimetable(900_000),
  new DeltaTriggerTimetable({ minutes: 15 }, { interval: { hours: 1 } }),
  new DeltaTriggerTimetable({ months: 1, days: 2 }, {
    interval: { years: 1 }, timezone: 'Europe/Berlin',
  }),
  new DeltaDataIntervalTimetable({ days: 1 }),
  new DeltaDataIntervalTimetable({ months: 1 }, { timezone: 'Europe/Berlin' }),
];

for (const [index, schedule] of schedules.entries()) {
  test(`stored delta timetable ${index} restores its definition and schedule`, () => {
    const dag = new DAG({
      dagId: `delta_${index}`, schedule, tasks: [task('work', () => 1)],
      startDate: new Date('2024-01-31T11:00:00Z'),
    });
    const definition = JSON.parse(JSON.stringify(dag.toDefinition()));
    const restored = deserializeDAGDefinition(definition);
    assert.deepEqual(restored.toDefinition().timetableDefinition, definition.timetableDefinition);
    for (const catchup of [true, false]) {
      const restriction = {
        earliest: dag.startDate, latest: null, catchup, now: new Date('2024-04-15T12:00:00Z'),
      };
      const first = schedule.nextRunInfo(null, restriction);
      const restoredFirst = restored.timetable.nextRunInfo(null, restriction);
      assert.deepEqual(restoredFirst, first);
      assert.deepEqual(
        restored.timetable.nextRunInfo(restoredFirst, restriction),
        schedule.nextRunInfo(first, restriction),
      );
    }
  });
}

test('backfill planning restores a stored delta data interval timetable', () => {
  const dag = new DAG({
    dagId: 'daily_delta', schedule: new DeltaDataIntervalTimetable({ days: 1 }),
    startDate: new Date('2026-01-01T00:00:00Z'), tasks: [task('work', () => 1)],
  });
  const runs = planBackfillRuns(
    JSON.parse(JSON.stringify(dag.toDefinition())),
    new Date('2026-01-01T00:00:00Z'), new Date('2026-01-03T00:00:00Z'), false,
    new Date('2026-01-10T00:00:00Z'),
  );
  assert.deepEqual(runs.map((run) => run.logicalDate.toISOString()), [
    '2026-01-01T00:00:00.000Z', '2026-01-02T00:00:00.000Z', '2026-01-03T00:00:00.000Z',
  ]);
});

test('serialized partitioned asset schedules and legacy cron schedules are restored', () => {
  const source = asset('test://orders');
  const schedule = new PartitionedAssetTimetable({
    assets: source, defaultPartitionMapper: new StartOfDayMapper(), batchAssetEvents: true,
  });
  const dag = new DAG({ dagId: 'partitioned', schedule, tasks: [task('work', () => 1)] });
  const definition = JSON.parse(JSON.stringify(dag.toDefinition()));
  const restored = deserializeDAGDefinition(definition);
  assert.ok(restored.timetable instanceof PartitionedAssetTimetable);
  assert.deepEqual(restored.toDefinition().timetableDefinition, definition.timetableDefinition);
  assert.deepEqual(restored.toDefinition().assetScheduleDefinition, definition.assetScheduleDefinition);
  assert.throws(() => deserializeDAGDefinition({ ...definition, assetScheduleDefinition: null }), /require an asset schedule/);

  const legacy = new DAG({ dagId: 'legacy', schedule: '@daily', tasks: [task('work', () => 1)] }).toDefinition();
  const legacyRestored = deserializeDAGDefinition({ ...legacy, timetableDefinition: null });
  assert.equal(legacyRestored.schedule, '@daily');
  assert.ok(legacyRestored.timetable);
});

test('partitioned schedules restore mappers for each asset and alias', () => {
  const source = asset('test://orders');
  const alias = assetAlias('daily_orders');
  const schedule = new PartitionedAssetTimetable({
    assets: source.and(alias),
    defaultPartitionMapper: new IdentityMapper(),
    partitionMapperConfig: {
      [source.uri]: new StartOfDayMapper({ timezone: 'Europe/Berlin' }),
      daily_orders: new StartOfDayMapper({ timezone: 'UTC' }),
    },
  });
  const definition = JSON.parse(JSON.stringify(new DAG({
    dagId: 'partition_mappers', schedule, tasks: [task('work', () => 1)],
  }).toDefinition()));
  const restored = deserializeDAGDefinition(definition);
  assert.deepEqual(restored.toDefinition().timetableDefinition, definition.timetableDefinition);
  assert.equal(restored.timetable.getPartitionMapper({ type: 'asset', uri: source.uri }).timezone, 'Europe/Berlin');
  assert.equal(restored.timetable.getPartitionMapper({ type: 'asset_alias', name: 'daily_orders' }).timezone, 'UTC');
  assert.equal(restored.timetable.getPartitionMapper({ type: 'asset', uri: 'test://other' }).type, 'identity');
  assert.equal(restored.timetable.resolvePartitionDate('2026-01-02'), null);
});
