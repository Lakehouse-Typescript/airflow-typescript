import assert from 'node:assert/strict';
import test from 'node:test';
import { DeltaDataIntervalTimetable, DeltaTriggerTimetable } from '../dist/index.js';
import { addDelta } from '../dist/timetable/delta.js';

const cases = [
  {
    name: 'monthly intervals after a short month',
    delta: { months: 1 }, timezone: 'UTC',
    earliest: '2024-01-31T00:00:00Z', now: '2025-03-01T00:00:00Z',
    start: '2025-01-29T00:00:00.000Z', end: '2025-02-28T00:00:00.000Z',
  },
  {
    name: 'yearly intervals after leap day',
    delta: { years: 1 }, timezone: 'UTC',
    earliest: '2024-02-29T00:00:00Z', now: '2025-02-28T00:00:00Z',
    start: '2024-02-29T00:00:00.000Z', end: '2025-02-28T00:00:00.000Z',
  },
  {
    name: 'monthly intervals in a local timezone',
    delta: { months: 1 }, timezone: 'Europe/Berlin',
    earliest: '2024-01-31T11:00:00Z', now: '2024-03-30T12:00:00Z',
    start: '2024-02-29T11:00:00.000Z', end: '2024-03-29T11:00:00.000Z',
  },
];

for (const item of cases) {
  test(`catchup-disabled ${item.name} use scheduled boundaries`, () => {
    const timetable = new DeltaDataIntervalTimetable(item.delta, { timezone: item.timezone });
    const restriction = {
      earliest: new Date(item.earliest), latest: null, now: new Date(item.now), catchup: true,
    };
    let lastCompleted = null;
    for (let step = 0; step < 100; step += 1) {
      const next = timetable.nextRunInfo(lastCompleted, restriction);
      if (next.runAfter > restriction.now) break;
      lastCompleted = next;
    }
    const skipped = timetable.nextRunInfo(null, { ...restriction, catchup: false });
    assert.equal(skipped.dataInterval.start.toISOString(), item.start);
    assert.equal(skipped.dataInterval.end.toISOString(), item.end);
    assert.deepEqual(skipped, lastCompleted);
  });
}

test('delta schedules validate durations and previous intervals', () => {
  for (const delta of [null, [], { fortnights: 1 }, { days: -1 }, 0, {},
    { years: Number.MAX_SAFE_INTEGER }, { weeks: Number.MAX_SAFE_INTEGER }, 8_640_000_000_000_001]) {
    assert.throws(() => new DeltaDataIntervalTimetable(delta));
  }
  for (const timezone of ['', 'Invalid/Zone']) {
    assert.throws(() => new DeltaTriggerTimetable(1000, { timezone }));
  }
  const now = new Date('2026-01-01T00:00:00Z');
  const restriction = { earliest: null, latest: null, now, catchup: false };
  const missingInterval = { logicalDate: null, dataInterval: null, runAfter: now };
  for (const timetable of [new DeltaDataIntervalTimetable(1000), new DeltaTriggerTimetable(1000, { interval: {} })]) {
    assert.throws(() => timetable.nextRunInfo(missingInterval, restriction), /previous data interval/);
    assert.throws(() => timetable.inferManualDataInterval(new Date(NaN)), /valid Date/);
    assert.equal(timetable.inferManualDataInterval(now).end.getTime(), now.getTime());
  }
  assert.equal(new DeltaTriggerTimetable(1000).nextRunInfo(null, restriction).runAfter.getTime(), now.getTime());
  assert.equal(new DeltaDataIntervalTimetable(1000).nextRunInfo(null, {
    ...restriction, latest: new Date(+now - 10_000),
  }), null);
});

test('calendar deltas resolve daylight-saving gaps and repeated times', () => {
  const month = { type: 'calendar', years: 0, months: 1, milliseconds: 0 };
  assert.equal(addDelta(new Date('2024-02-10T07:30:00Z'), month, 'America/New_York').toISOString(),
    '2024-03-10T07:30:00.000Z');
  assert.equal(addDelta(new Date('2024-10-03T05:30:00Z'), month, 'America/New_York').toISOString(),
    '2024-11-03T05:30:00.000Z');
  assert.throws(() => addDelta(new Date(8_640_000_000_000_000), { type: 'elapsed', milliseconds: 1 }, 'UTC'), /date range/);
  assert.throws(() => addDelta(new Date('2024-01-01T00:00:00Z'), { ...month, years: 1_000_000 }, 'UTC'), /date range/);
});

test('calendar schedules preserve a future start and validate duration limits', () => {
  const now = new Date('2026-01-01T00:00:00Z');
  const earliest = new Date('2026-03-01T00:00:00Z');
  const timetable = new DeltaDataIntervalTimetable({ months: 1 });
  const limits = { earliest, latest: null, now, catchup: false };
  const next = timetable.nextRunInfo(null, limits);
  assert.equal(next.dataInterval.start.getTime(), earliest.getTime());
  assert.equal(next.dataInterval.end.toISOString(), '2026-04-01T00:00:00.000Z');
  assert.equal(timetable.nextRunInfo(null, { ...limits, earliest: null, catchup: true }), null);
  assert.equal(new DeltaDataIntervalTimetable(1000).nextRunInfo(null,
    { ...limits, earliest: null, catchup: true }), null);
  assert.throws(() => new DeltaDataIntervalTimetable({ days: 100_000_001 }), /date range/);
});

test('calendar schedules bound the work needed to skip a long history', () => {
  const timetable = new DeltaDataIntervalTimetable({ months: 1 });
  assert.throws(() => timetable.nextRunInfo(null, {
    earliest: new Date('1000-01-01T00:00:00Z'),
    latest: null,
    now: new Date('+012000-01-01T00:00:00Z'),
    catchup: false,
  }), /too many boundary steps/);
});
