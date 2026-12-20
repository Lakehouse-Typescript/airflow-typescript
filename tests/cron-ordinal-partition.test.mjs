import assert from 'node:assert/strict';
import test from 'node:test';
import { CronPartitionTimetable, CronTriggerTimetable } from '../dist/index.js';

test('ordinal weekday schedules validate lists and advance between weekdays', () => {
  assert.throws(() => new CronTriggerTimetable('0 0 * * MON#1,TUE'), /ordinals for every entry/);
  const timetable = new CronTriggerTimetable('0 0 * * MON#1,TUE#2');
  const restriction = { earliest: new Date('2026-01-01T00:00:00Z'), latest: null,
    now: new Date('2026-01-01T00:00:00Z'), catchup: true };
  const first = timetable.nextRunInfo(null, restriction);
  const second = timetable.nextRunInfo(first, restriction);
  assert.equal(first.runAfter.toISOString(), '2026-01-05T00:00:00.000Z');
  assert.equal(second.runAfter.toISOString(), '2026-01-13T00:00:00.000Z');
  for (const year of ['1969', '2100', '2026/0']) {
    assert.throws(() => new CronTriggerTimetable('0 0 1 1 * 0 ' + year), /Cron years/);
  }
  assert.throws(() => new CronTriggerTimetable('@daily', { interval: { months: 1 } }).intervalMs, /calendar interval/);
});

test('partition dates reject offsets inconsistent with the timetable timezone', () => {
  const timetable = new CronPartitionTimetable('@daily', { timezone: 'UTC', keyFormat: '%Y-%m-%d %H:%M:%S%z' });
  assert.equal(timetable.resolvePartitionDate('2026-01-01 00:00:00+0000').toISOString(), '2026-01-01T00:00:00.000Z');
  assert.throws(() => timetable.resolvePartitionDate('2026-01-01 00:00:00+0100'), /Invalid partition key/);
});

test('partition dates require repeated format fields to agree', () => {
  const timetable = new CronPartitionTimetable('@daily', { timezone: 'UTC', keyFormat: '%Y-%m-%d-%m' });
  assert.equal(timetable.resolvePartitionDate('2026-01-02-01').toISOString(), '2026-01-02T00:00:00.000Z');
  assert.throws(() => timetable.resolvePartitionDate('2026-01-02-02'), /Invalid partition key/);
});

test('partition dates reject offsets outside the clock range', () => {
  const timetable = new CronPartitionTimetable('@daily', { keyFormat: '%Y-%m-%d %H:%M:%S%z' });
  for (const offset of ['+2400', '-0060', '+000060']) {
    assert.throws(() => timetable.resolvePartitionDate('2026-01-01 00:00:00' + offset), /Invalid partition key/);
  }
});
