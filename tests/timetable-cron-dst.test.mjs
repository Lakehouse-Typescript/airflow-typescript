import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import test from 'node:test';
import { CronDataIntervalTimetable, CronPartitionTimetable, CronTriggerTimetable } from '../dist/index.js';

const cases = JSON.parse(await readFile(new URL('./fixtures/airflow-cron-3.1.7.json', import.meta.url), 'utf8'));
const date = (value) => new Date(value);
const previous = (instant) => ({
  logicalDate: instant, dataInterval: { start: instant, end: instant }, runAfter: instant,
});

for (const { expression, timezone, current, next, aligned, start } of cases) {
  test(`Airflow cron reference ${expression} in ${timezone} at ${current}`, () => {
    const instant = date(current);
    const trigger = new CronTriggerTimetable(expression, { timezone });
    const interval = new CronDataIntervalTimetable(expression, { timezone });
    const run = trigger.nextRunInfo(previous(instant), {
      earliest: null, latest: null, catchup: true, now: instant,
    });
    const manual = interval.inferManualDataInterval(instant);
    assert.equal(run.runAfter.getTime(), date(next).getTime());
    assert.equal(manual.end.getTime(), date(aligned).getTime());
    assert.equal(manual.start.getTime(), date(start).getTime());
  });
}

test('six-field cron expressions put seconds last', () => {
  const timetable = new CronTriggerTimetable('15 8 * * * 30');
  const instant = date('2026-01-01T08:15:29Z');
  const run = timetable.nextRunInfo(previous(instant), {
    earliest: null, latest: null, catchup: true, now: instant,
  });
  assert.equal(run.runAfter.toISOString(), '2026-01-01T08:15:30.000Z');
});

test('year fields are validated and exhausted schedules report their boundary', () => {
  assert.throws(() => new CronTriggerTimetable('0 0 * * * 0 2100'), /Invalid cron expression/);
  assert.throws(() => new CronTriggerTimetable('0 0 * * * 0 */0'), /Invalid cron expression/);
  assert.throws(() => new CronTriggerTimetable('0 0 32W * *'), /Invalid cron expression/);
  const timetable = new CronTriggerTimetable('0 0 1 1 * 0 2024');
  const instant = date('2024-01-01T00:00:00Z');
  assert.throws(() => timetable.nextRunInfo(previous(instant), {
    earliest: null, latest: null, catchup: true, now: instant,
  }), /No cron occurrence/);
});

test('partition keys distinguish both occurrences of a repeated local hour', () => {
  const timetable = new CronPartitionTimetable('0 * * * *', {
    timezone: 'Europe/Berlin', keyFormat: '%Y-%m-%dT%H:%M:%S%z',
  });
  const first = date('2024-10-27T00:00:00Z');
  const restriction = { earliest: null, latest: null, catchup: true, now: first };
  const run = timetable.nextRunInfo(previous(first), restriction);
  const following = timetable.nextRunInfo(run, restriction);
  assert.equal(run.partitionKey, '2024-10-27T02:00:00+0100');
  assert.equal(following.partitionKey, '2024-10-27T03:00:00+0100');
  for (const instant of [first, date('2024-10-27T01:00:00Z')]) {
    const scheduled = timetable.nextRunInfo(previous(new Date(instant.getTime() - 3_600_000)), restriction);
    assert.equal(scheduled.partitionDate.getTime(), instant.getTime());
    assert.equal(timetable.resolvePartitionDate(scheduled.partitionKey).getTime(), instant.getTime());
  }
  assert.equal(new CronPartitionTimetable('@daily').keyFormat, '%Y-%m-%dT%H:%M:%S');
});

test('an offset-free partition format resolves the later local occurrence', () => {
  const timetable = new CronPartitionTimetable('30 2 * * *', {
    timezone: 'Europe/Berlin', keyFormat: '%Y-%m-%dT%H:%M:%S',
  });
  assert.equal(timetable.resolvePartitionDate('2024-10-27T02:30:00').toISOString(), '2024-10-27T01:30:00.000Z');
  const run = timetable.nextRunInfo(previous(date('2024-10-26T00:30:00Z')), {
    earliest: null, latest: null, catchup: true, now: date('2024-10-26T00:30:00Z'),
  });
  assert.equal(run.partitionDate.toISOString(), '2024-10-27T01:30:00.000Z');
});

test('partition keys preserve historical timezone offsets with seconds', () => {
  const timetable = new CronPartitionTimetable('@daily', {
    timezone: 'Africa/Monrovia', keyFormat: '%Y-%m-%dT%H:%M:%S%z',
  });
  const instant = date('1970-12-31T00:44:30Z');
  const run = timetable.nextRunInfo(previous(instant), {
    earliest: null, latest: null, catchup: true, now: instant,
  });
  assert.equal(run.partitionKey, '1971-01-01T00:00:00-004430');
  assert.equal(timetable.resolvePartitionDate(run.partitionKey).getTime(), run.partitionDate.getTime());
});
