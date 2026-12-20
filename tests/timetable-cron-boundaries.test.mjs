import assert from 'node:assert/strict';
import test from 'node:test';
import {
  CronDataIntervalTimetable, CronPartitionTimetable, CronTriggerTimetable, MultipleCronTriggerTimetable,
} from '../dist/index.js';
import { normalizeCronExpression, shiftCronOccurrenceWithinSchedule } from '../dist/timetable/cron.js';

const date = (value) => new Date(value);
const restriction = (now, overrides = {}) => ({ earliest: null, latest: null, catchup: false, now: date(now), ...overrides });
const previous = (value) => ({ logicalDate: date(value), runAfter: date(value),
  dataInterval: { start: date(value), end: date(value) } });

test('cron triggers choose the first run around the immediate window', () => {
  const near = restriction('2026-01-02T00:03:00Z');
  const midday = restriction('2026-01-02T12:00:00Z');
  for (const runImmediately of [true, false, null, 0, 60_000, 300_000]) {
    const timetable = new CronTriggerTimetable('@daily', { runImmediately, intervalMs: 3_600_000 });
    const first = timetable.nextRunInfo(null, near);
    assert.equal(first.runAfter.toISOString(), [true, false, null, 300_000].includes(runImmediately)
      ? '2026-01-02T00:00:00.000Z' : '2026-01-03T00:00:00.000Z');
    const next = timetable.nextRunInfo(null, midday);
    assert.equal(next.runAfter.toISOString(), runImmediately === true
      ? '2026-01-02T00:00:00.000Z' : '2026-01-03T00:00:00.000Z');
    assert.equal(first.dataInterval.end - first.dataInterval.start, 3_600_000);
    assert.equal(timetable.inferManualDataInterval(near.now).end.getTime(), near.now.getTime());
    assert.equal(timetable.nextRunInfo(null, { ...near, latest: date('2026-01-01T00:00:00Z') }), null);
  }
  const multiple = new MultipleCronTriggerTimetable(['@daily', '0 12 * * *'], { interval: { months: 1 } });
  assert.throws(() => multiple.intervalMs, /calendar interval/);
  assert.equal(multiple.inferManualDataInterval(near.now).end.getTime(), near.now.getTime());
});

test('finite cron schedules expose their boundaries and advance only within the schedule', () => {
  const expression = '0 0 1 1 * 0 2024-2025';
  const first = date('2024-01-01T00:00:00Z');
  const last = date('2025-01-01T00:00:00Z');
  assert.deepEqual(shiftCronOccurrenceWithinSchedule(expression, first, -1, 'UTC'), { date: first, remaining: 1 });
  assert.deepEqual(shiftCronOccurrenceWithinSchedule(expression, last, 1, 'UTC'), { date: last, remaining: 1 });
  assert.deepEqual(shiftCronOccurrenceWithinSchedule(expression, first, 1, 'UTC'), { date: last, remaining: 0 });
  const finite = new CronTriggerTimetable(expression, { runImmediately: true });
  assert.equal(finite.nextRunInfo(null, restriction('2023-01-01T00:00:00Z')).runAfter.getTime(), first.getTime());
  assert.equal(finite.nextRunInfo(null, restriction('2026-01-01T00:00:00Z')).runAfter.getTime(), last.getTime());
  assert.throws(() => new CronTriggerTimetable(expression, { runImmediately: 0 })
    .nextRunInfo(null, restriction('2026-01-01T00:00:00Z')), /No cron occurrence/);
  const multiple = new MultipleCronTriggerTimetable([expression, '@daily']);
  assert.ok(multiple.nextRunInfo(null, restriction('2026-01-01T00:00:00Z')));
  const interval = new CronDataIntervalTimetable(expression);
  assert.equal(interval.nextRunInfo(null, restriction('2026-01-01T00:00:00Z', { latest: date('2023-12-31T00:00:00Z') })), null);
  assert.equal(new CronDataIntervalTimetable('@daily').nextRunInfo(null,
    restriction('2026-01-01T00:00:00Z', { catchup: true })), null);
  assert.throws(() => finite.nextRunInfo({ ...previous(first), dataInterval: null }, restriction(first)), /previous data interval/);
  assert.throws(() => interval.nextRunInfo({ ...previous(first), dataInterval: null }, restriction(first)), /previous data interval/);
});

test('catchup starts without an earliest date and resumes intervals after a schedule change', () => {
  const now = date('2026-01-02T12:00:00Z');
  const catchup = { earliest: null, latest: null, catchup: true, now };
  const immediate = new CronTriggerTimetable('@daily', { runImmediately: true });
  const next = new CronTriggerTimetable('@daily', { runImmediately: 0 });
  assert.equal(immediate.nextRunInfo(null, catchup).runAfter.toISOString(), '2026-01-02T00:00:00.000Z');
  assert.equal(next.nextRunInfo(null, catchup).runAfter.toISOString(), '2026-01-03T00:00:00.000Z');

  const start = date('2026-01-02T12:00:00Z');
  const end = date('2026-01-02T23:00:00Z');
  const previousRun = { logicalDate: start, runAfter: end, dataInterval: { start, end } };
  const interval = new CronDataIntervalTimetable('@daily');
  const resumed = interval.nextRunInfo(previousRun, catchup);
  assert.equal(resumed.dataInterval.start.toISOString(), '2026-01-03T00:00:00.000Z');
  assert.equal(resumed.dataInterval.end.toISOString(), '2026-01-04T00:00:00.000Z');
});

test('partition keys validate formats, repeated fields and calendar values', () => {
  const timetable = new CronPartitionTimetable('@daily', { keyFormat: '%Y/%m/%d %H:%M:%S.%f%z %Z %% %Y' });
  assert.equal(timetable.nextRunInfo(null, restriction('2026-01-02T12:00:00Z', {
    latest: date('2026-01-01T00:00:00Z'),
  })), null);
  const runs = [...timetable.iterPartitionRunInfos(date('2026-01-01T00:00:00Z'), date('2026-01-02T00:00:00Z'))];
  assert.equal(runs.length, 2);
  assert.equal(runs[0].partitionKey, '2026/01/01 00:00:00.000000+0000 UTC % 2026');
  assert.equal(timetable.resolvePartitionDate(runs[0].partitionKey).toISOString(), '2026-01-01T00:00:00.000Z');
  assert.equal(timetable.resolvePartitionDate(null), null);
  for (const key of ['bad', '2026/02/30 00:00:00.000000+0000 UTC % 2026',
    '2026/01/01 00:00:00.000000+2500 UTC % 2026', '2026/01/01 00:00:00.000000+0000 UTC % 2025']) {
    assert.throws(() => timetable.resolvePartitionDate(key), /Invalid partition key/);
  }
  for (const keyFormat of ['', '%', '%Q']) assert.throws(() => new CronPartitionTimetable('@daily', { keyFormat }), TypeError);
  for (const runOffset of [0.5, 100_001, -100_001]) {
    assert.throws(() => new CronPartitionTimetable('@daily', { runOffset }), RangeError);
  }
  for (const value of ['', '@once', '@continuous']) assert.throws(() => normalizeCronExpression(value), TypeError);
  assert.throws(() => new CronTriggerTimetable('@daily', { timezone: 'Invalid/Zone' }), /timezone/);
  assert.throws(() => new CronTriggerTimetable('@daily', { interval: { days: 1 }, intervalMs: 1 }), TypeError);
  assert.throws(() => new CronTriggerTimetable('@daily', { runImmediately: -1 }), RangeError);
  assert.throws(() => new MultipleCronTriggerTimetable([]), TypeError);
});


test('multiple cron schedules continue when a finite schedule is exhausted', () => {
  const finite = '0 0 1 1 * 0 2024';
  const now = date('2026-01-02T12:00:00Z');
  const limits = restriction(now);
  const recurring = new MultipleCronTriggerTimetable([finite, '@daily'], { runImmediately: 0 });
  assert.equal(recurring.nextRunInfo(null, limits).runAfter.toISOString(), '2026-01-03T00:00:00.000Z');

  const exhausted = new MultipleCronTriggerTimetable([finite, '0 0 1 1 * 0 2025'], { runImmediately: 0 });
  assert.equal(exhausted.nextRunInfo(null, limits), null);
  assert.throws(() => recurring.nextRunInfo(null, { ...limits, now: date(NaN) }), /valid date/);
  assert.equal(recurring.intervalMs, 0);
  assert.equal(new CronTriggerTimetable('@daily', { intervalMs: 500 }).intervalMs, 500);
});

test('ordinal weekday branches advance after one finite branch ends', () => {
  const timetable = new CronTriggerTimetable('0 0 * * MON#1,TUE#2 0 2026', { runImmediately: 0 });
  const limits = restriction('2026-12-06T12:00:00Z', { catchup: true, earliest: date('2026-12-06T00:00:00Z') });
  const first = timetable.nextRunInfo(null, limits);
  const second = timetable.nextRunInfo(first, limits);
  assert.equal(first.runAfter.toISOString(), '2026-12-07T00:00:00.000Z');
  assert.equal(second.runAfter.toISOString(), '2026-12-08T00:00:00.000Z');
  assert.throws(() => timetable.nextRunInfo(second, limits), /No cron occurrence/);
});

test('data intervals select complete periods at the edges of a finite schedule', () => {
  const timetable = new CronDataIntervalTimetable('0 0 1-4 1 * 0 2026');
  for (const [now, start, end] of [
    ['2025-12-31T12:00:00Z', '2026-01-01', '2026-01-02'],
    ['2026-01-02T00:00:00Z', '2026-01-01', '2026-01-02'],
    ['2026-01-02T12:00:00Z', '2026-01-01', '2026-01-02'],
    ['2026-01-05T12:00:00Z', '2026-01-03', '2026-01-04'],
  ]) {
    const info = timetable.nextRunInfo(null, restriction(now));
    assert.equal(info.dataInterval.start.toISOString(), start + 'T00:00:00.000Z');
    assert.equal(info.dataInterval.end.toISOString(), end + 'T00:00:00.000Z');
  }
  assert.throws(() => new CronDataIntervalTimetable('invalid cron'), /Invalid cron expression/);
});
