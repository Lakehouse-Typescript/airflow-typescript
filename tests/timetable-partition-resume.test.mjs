import assert from 'node:assert/strict';
import test from 'node:test';
import { CronDataIntervalTimetable, CronPartitionTimetable, CronTriggerTimetable } from '../dist/index.js';

const date = (day) => new Date(`2026-01-${String(day).padStart(2, '0')}T00:00:00Z`);
const restriction = (overrides = {}) => ({
  earliest: date(1), latest: null, catchup: true, now: date(6), ...overrides,
});

test('partition schedules resume after a backfill using the original run cadence', () => {
  const backfill = {
    logicalDate: null, dataInterval: null, runAfter: date(3),
    partitionDate: date(3), partitionKey: '2026-01-03T00:00:00',
  };
  for (const [offset, nextRunDay] of [[-2, 6], [-1, 5], [1, 3], [2, 2]]) {
    const timetable = new CronPartitionTimetable('@daily', { runOffset: offset });
    const next = timetable.nextRunInfo(backfill, restriction());
    assert.equal(next.runAfter.getTime(), date(nextRunDay).getTime());
    assert.equal(next.partitionDate.getTime(), date(4).getTime());
    assert.equal(next.partitionKey, '2026-01-04T00:00:00');
    assert.equal(timetable.nextRunInfo(next, restriction()).partitionDate.getTime(), date(5).getTime());
  }
});

test('partition offsets respect finite cron and latest boundaries', () => {
  const expression = '0 0 1-4 1 * 0 2026';
  const forward = new CronPartitionTimetable(expression, { runOffset: 2 });
  const first = forward.nextRunInfo(null, restriction());
  const second = forward.nextRunInfo(first, restriction());
  assert.equal(first.partitionDate.getTime(), date(3).getTime());
  assert.equal(second.partitionDate.getTime(), date(4).getTime());
  assert.equal(forward.nextRunInfo(second, restriction()), null);

  const backward = new CronPartitionTimetable(expression, { runOffset: -2 });
  assert.equal(backward.nextRunInfo(null, restriction({ latest: date(2) })), null);
  const delayed = backward.nextRunInfo(null, restriction({ latest: date(3) }));
  assert.equal(delayed.runAfter.getTime(), date(3).getTime());
  assert.equal(delayed.partitionDate.getTime(), date(1).getTime());
});

test('partition keys reject local times in a daylight saving gap', () => {
  const timetable = new CronPartitionTimetable('@daily', { timezone: 'Europe/Berlin' });
  assert.throws(() => timetable.resolvePartitionDate('2024-03-31T02:30:00'), /does not exist/);
  assert.equal(timetable.resolvePartitionDate('2024-03-31T03:30:00').toISOString(), '2024-03-31T01:30:00.000Z');
});

test('cron timetables validate interval and manual run inputs', () => {
  assert.throws(() => new CronTriggerTimetable('@daily', { intervalMs: -1 }), /intervalMs/);
  assert.throws(() => new CronTriggerTimetable('@daily', { timezone: '' }), /timezone/);
  for (const timetable of [new CronTriggerTimetable('@daily'), new CronDataIntervalTimetable('@daily')]) {
    for (const value of [new Date(NaN), null]) {
      assert.throws(() => timetable.inferManualDataInterval(value), /valid Date/);
    }
  }
});
