import assert from 'node:assert/strict';
import test from 'node:test';
import { DeltaDataIntervalTimetable, DeltaTriggerTimetable } from '../dist/index.js';
import { logicalDateRestriction } from '../dist/backfill.js';

const date = (text) => new Date(text + 'T00:00:00Z');

test('calendar backfills retain the DAG start as the scheduling anchor', () => {
  const from = date('2025-03-01'), to = date('2025-04-01'), start = date('2025-01-01'), now = date('2025-06-01');
  for (const timetable of [new DeltaDataIntervalTimetable({ months: 1 }),
    new DeltaTriggerTimetable({ months: 1 }, { interval: { months: 1 } })]) {
    const range = logicalDateRestriction(timetable, from, to, now, start, null);
    assert.equal(+range.earliest, +start);
    assert.ok(+range.latest >= +to);
    assert.equal(logicalDateRestriction(timetable, from, to, now, date('2026-01-01'), null), null);
  }
});

test('delta intervals recover a zero-length boundary and reject a stalled interval', () => {
  const timetable = new DeltaDataIntervalTimetable({ days: 1 });
  const start = date('2025-01-10');
  const restriction = { earliest: null, latest: null, now: date('2025-02-01'), catchup: true };
  const previous = { logicalDate: start, dataInterval: { start, end: start }, runAfter: start };
  assert.equal(timetable.nextRunInfo(previous, restriction).logicalDate.toISOString(), '2025-01-11T00:00:00.000Z');
  assert.throws(() => timetable.nextRunInfo({ ...previous, dataInterval: { start, end: date('2025-01-01') } }, restriction), /did not advance/);
});
