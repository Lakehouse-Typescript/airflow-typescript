import assert from 'node:assert/strict';
import test from 'node:test';
import { ContinuousTimetable, EventsTimetable, OnceTimetable, PartitionedAtRuntime } from '../dist/index.js';
import { createDagRunInfo } from '../dist/timetable/types.js';
import { deserializeTimetable, serializeTimetable } from '../dist/timetable/serialization.js';
import { computeTaskRetryDelayMs } from '../dist/retry-delay.js';
import { yamlSensorOptions } from '../dist/yaml-sensor-options.js';

const date = (day) => new Date(Date.UTC(2026, 0, day));
const restriction = (extra = {}) => ({ earliest: date(1), latest: null, catchup: true, now: date(4), ...extra });

test('event timetables sort, restrict and restore event dates', () => {
  const events = new EventsTimetable([date(3), date(1), date(2), date(2)], { restrictToEvents: true });
  assert.deepEqual(events.eventDates, [date(1), date(2), date(3)]);
  events.eventDates[0].setUTCFullYear(2000);
  assert.deepEqual(events.eventDates[0], date(1));
  const first = events.nextRunInfo(null, restriction());
  assert.deepEqual(first.logicalDate, date(1));
  const second = events.nextRunInfo(first, restriction());
  assert.deepEqual(second.logicalDate, date(2));
  assert.equal(events.nextRunInfo(second, restriction({ latest: date(2) })), null);
  assert.equal(events.nextRunInfo(null, restriction({ catchup: false })), null);
  assert.deepEqual(events.inferManualDataInterval(date(0)).start, date(1));
  assert.deepEqual(events.inferManualDataInterval(date(4)).start, date(3));
  assert.deepEqual(new EventsTimetable([]).inferManualDataInterval(date(4)).start, date(4));
  assert.deepEqual(new EventsTimetable([date(1)]).inferManualDataInterval(date(4)).start, date(4));
  const restored = deserializeTimetable(serializeTimetable(events));
  assert.deepEqual(restored.eventDates, events.eventDates);
  assert.equal(restored.restrictToEvents, true);
  assert.throws(() => new EventsTimetable([date(2), date(1)], { presorted: true }), /ascending/);
  assert.throws(() => new EventsTimetable([new Date('invalid')]), /valid dates/);
  for (const [option, message] of [
    [{ restrictToEvents: 'yes' }, /restrictToEvents/],
    [{ presorted: 1 }, /presorted/],
    [{ description: null }, /description/],
  ]) {
    assert.throws(() => new EventsTimetable([date(1)], option), message);
  }
  assert.throws(() => events.inferManualDataInterval(new Date('invalid')), /valid date/);
});

test('simple timetables preserve interval boundaries and limits', () => {
  const once = new OnceTimetable();
  const first = once.nextRunInfo(null, restriction());
  assert.deepEqual(first, createDagRunInfo(date(1), date(1)));
  assert.equal(once.nextRunInfo(first, restriction()), null);
  assert.equal(once.nextRunInfo(null, restriction({ earliest: null, latest: date(3) })), null);
  const continuous = new ContinuousTimetable();
  assert.deepEqual(continuous.nextRunInfo(null, restriction()).dataInterval, { start: date(1), end: date(4) });
  assert.deepEqual(continuous.nextRunInfo(createDagRunInfo(date(1), date(2)), restriction()).dataInterval,
    { start: date(2), end: date(4) });
  assert.deepEqual(continuous.nextRunInfo(createDagRunInfo(date(4), date(6)), restriction()).dataInterval,
    { start: date(1), end: date(3) });
  assert.equal(continuous.nextRunInfo(null, restriction({ latest: date(3) })), null);
  assert.throws(() => continuous.nextRunInfo({ dataInterval: null }, restriction()), /previous data interval/);
  for (const timetable of [once, continuous, new PartitionedAtRuntime()]) {
    assert.deepEqual(timetable.inferManualDataInterval(date(2)), { start: date(2), end: date(2) });
    assert.equal(deserializeTimetable(serializeTimetable(timetable)).constructor, timetable.constructor);
    assert.throws(() => timetable.inferManualDataInterval(new Date('invalid')), /valid Date/);
  }
  assert.equal(new PartitionedAtRuntime().nextRunInfo(null, restriction()), null);
});

test('retry delays are stable and respect configured caps', () => {
  const options = { baseDelayMs: 1000, exponentialBackoff: 2, maxRetryDelayMs: null,
    globalMaxRetryDelayMs: 60_000, dagId: 'dag', taskId: 'task', logicalDate: date(1), failedTryNumber: 2 };
  const value = computeTaskRetryDelayMs(options);
  assert.ok([2000, 3000].includes(value));
  assert.equal(computeTaskRetryDelayMs(options), value);
  assert.equal(computeTaskRetryDelayMs({ ...options, maxRetryDelayMs: 1500 }), 1500);
  assert.equal(computeTaskRetryDelayMs({ ...options, globalMaxRetryDelayMs: 500 }), 0);
  assert.equal(computeTaskRetryDelayMs({ ...options, failedTryNumber: 9999, maxRetryDelayMs: 5000 }), 5000);
  assert.equal(computeTaskRetryDelayMs({ ...options, exponentialBackoff: 1 }), 1000);
  assert.equal(computeTaskRetryDelayMs({ ...options, exponentialBackoff: 0 }), 1000);
  assert.ok(computeTaskRetryDelayMs({ ...options, logicalDate: null }) >= 2000);
});

test('YAML sensor options retain durations and deferral settings', () => {
  const result = yamlSensorOptions({ deferrable: true, poke_interval: 2, timeout: 10, max_wait: 4,
    mode: 'reschedule', soft_fail: true });
  assert.equal(result.deferrable, true);
  assert.equal(result.sensorOptions.pokeIntervalMs, 2000);
  assert.equal(result.sensorOptions.timeoutMs, 10_000);
  assert.equal(result.sensorOptions.maxWaitMs, 4000);
  assert.equal(yamlSensorOptions({ silent_fail: true }, true).deferrable, false);
  assert.equal(yamlSensorOptions({ deferrable: false }, true).deferrable, true);
  assert.throws(() => yamlSensorOptions({ mode: 'invalid' }), /mode/);
  assert.throws(() => yamlSensorOptions({ soft_fail: 'yes' }), /boolean/);
  assert.throws(() => yamlSensorOptions({ unknown: 1 }), /Unsupported/);
});
