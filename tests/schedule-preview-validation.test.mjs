import assert from 'node:assert/strict';
import test from 'node:test';
import {
  automatedRunInfo, getScheduleBounds, nextScheduledRunInfo, nextTimetableRunInfo, validateRunInfo,
} from '../dist/schedule-preview.js';
import { CronScheduleExhaustedError } from '../dist/timetable/cron.js';

const start = new Date('2026-01-01T00:00:00Z');
const end = new Date('2026-01-02T00:00:00Z');
const now = new Date('2026-01-03T00:00:00Z');
const interval = { start, end };
const info = { logicalDate: start, dataInterval: interval, runAfter: end };
const restriction = { earliest: start, latest: end, catchup: true, now };
const timetable = (next, options = {}) => ({
  description: 'test timetable', periodic: true, nextRunInfo: () => next, ...options,
});

test('timetable output must describe a consistent interval and partition', () => {
  assert.doesNotThrow(() => validateRunInfo(info));
  assert.doesNotThrow(() => validateRunInfo({ logicalDate: null, dataInterval: null, runAfter: end }));
  assert.doesNotThrow(() => validateRunInfo({ ...info, partitionKey: '2026-01-01', partitionDate: start }));
  for (const [value, error] of [
    [null, /together/], [{ ...info, logicalDate: null }, /together/],
    [{ ...info, dataInterval: 'invalid' }, /together/],
    [{ ...info, runAfter: new Date(NaN) }, /runAfter/],
    [{ ...info, logicalDate: '2026-01-01' }, /logicalDate/],
    [{ ...info, dataInterval: { start: new Date(NaN), end } }, /dataInterval.start/],
    [{ ...info, dataInterval: { start, end: new Date(NaN) } }, /dataInterval.end/],
    [{ ...info, dataInterval: { start, end: new Date(0) } }, /at or after/],
    [{ ...info, logicalDate: end }, /must equal/],
    [{ ...info, partitionDate: new Date(NaN) }, /partitionDate/],
    [{ ...info, partitionKey: ' ' }, /partitionKey/],
    [{ ...info, partitionKey: 'x'.repeat(251) }, /partitionKey/],
    [{ ...info, partitionDate: start }, /requires a partitionKey/],
  ]) assert.throws(() => validateRunInfo(value), error);
});

test('schedule previews enforce timetable capabilities and date bounds', () => {
  assert.deepEqual(nextTimetableRunInfo(timetable(info), null, restriction), info);
  assert.throws(() => nextTimetableRunInfo(timetable(info, { partitioned: true }), null, restriction), /must return a partitionKey/);
  const partitioned = { ...info, partitionKey: 'day' };
  assert.throws(() => nextTimetableRunInfo(timetable(partitioned), null, restriction), /must be partitioned/);
  assert.deepEqual(nextTimetableRunInfo(timetable(partitioned, { partitioned: true }), null, restriction), partitioned);
  assert.deepEqual(nextTimetableRunInfo(timetable(partitioned, { partitionedAtRuntime: true }), null, restriction), partitioned);
  const noDate = { logicalDate: null, dataInterval: null, runAfter: end };
  assert.throws(() => nextTimetableRunInfo(timetable(noDate), null, restriction), /time-based timetable/);
  assert.deepEqual(nextTimetableRunInfo(timetable({ ...noDate, partitionKey: 'day' }, { partitioned: true }), null, restriction),
    { ...noDate, partitionKey: 'day' });
  assert.equal(nextTimetableRunInfo({ ...timetable(null), nextRunInfo() { throw new CronScheduleExhaustedError(); } }, null, restriction), null);
  assert.throws(() => nextTimetableRunInfo({ ...timetable(null), nextRunInfo() { throw new Error('broken'); } }, null, restriction), /broken/);
  for (const [field, value] of [['earliest', new Date(NaN)], ['latest', 'invalid'], ['now', null]]) {
    assert.throws(() => nextTimetableRunInfo(timetable(info), null, { ...restriction, [field]: value }), /valid date/);
  }
  assert.throws(() => nextTimetableRunInfo(timetable(info), null, { ...restriction, earliest: end, latest: start }), /earliest/);
  const bounds = { startDate: start, endDate: end, catchup: true, tasks: [{ startDate: new Date(0), endDate: now }] };
  assert.deepEqual(getScheduleBounds(bounds), { earliest: new Date(0), latest: now });
  assert.deepEqual(getScheduleBounds({ ...bounds, tasks: [{ endDate: now }, {}] }), { earliest: start, latest: end });
  assert.equal(nextScheduledRunInfo(timetable(info), { ...bounds, startDate: end, endDate: start, tasks: [] }, null, now), null);
  assert.throws(() => nextScheduledRunInfo(timetable(info), bounds, null, new Date(NaN)), /Scheduler time/);
  assert.equal(nextScheduledRunInfo(null, bounds, null, now), null);
});

test('automated runs reject partial intervals and retain their recorded dates', () => {
  const run = { dagId: 'dag', runId: 'run', runType: 'scheduled', logicalDate: start,
    dataIntervalStart: start, dataIntervalEnd: end, runAfter: end, partitionKey: null, partitionDate: null };
  assert.deepEqual(automatedRunInfo(run, null), { ...info, partitionKey: null, partitionDate: null });
  assert.throws(() => automatedRunInfo({ ...run, dataIntervalEnd: null }, null), /inconsistent time interval/);
  assert.throws(() => automatedRunInfo({ ...run, logicalDate: null }, null), /inconsistent time interval/);
  assert.deepEqual(automatedRunInfo({ ...run, logicalDate: null, dataIntervalStart: null, dataIntervalEnd: null }, null),
    { logicalDate: null, dataInterval: null, runAfter: end, partitionKey: null, partitionDate: null });
  assert.deepEqual(automatedRunInfo({ ...run, dataIntervalStart: null, dataIntervalEnd: null },
    { inferManualDataInterval: () => interval }), { ...info, partitionKey: null, partitionDate: null });
});
