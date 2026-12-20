import assert from 'node:assert/strict';
import test from 'node:test';
import { MultipleCronTriggerTimetable } from '../dist/index.js';

const date = (value) => new Date(value);
const restriction = (now, catchup = false) => ({
  earliest: date('2026-01-01T00:00:00Z'), latest: null, catchup, now: date(now),
});
const previous = (end, intervalMs) => {
  const runAfter = date(end);
  const start = new Date(runAfter.getTime() - intervalMs);
  return { logicalDate: start, dataInterval: { start, end: runAfter }, runAfter };
};

for (const intervalMs of [0, 86_400_000, 3 * 86_400_000]) {
  test(`multiple cron triggers choose due and upcoming runs with a ${intervalMs}ms interval`, () => {
    const timetable = new MultipleCronTriggerTimetable(['0 0 * * *', '0 12 * * *'], { intervalMs });
    const last = previous('2026-01-02T00:00:00Z', intervalMs);
    const upcoming = timetable.nextRunInfo(last, restriction('2026-01-02T10:00:00Z'));
    assert.equal(upcoming.runAfter.toISOString(), '2026-01-02T12:00:00.000Z');
    assert.equal(upcoming.logicalDate.getTime(), upcoming.runAfter.getTime() - intervalMs);

    const due = timetable.nextRunInfo(last, restriction('2026-01-04T14:00:00Z'));
    assert.equal(due.runAfter.toISOString(), '2026-01-04T12:00:00.000Z');
    const next = timetable.nextRunInfo(due, restriction('2026-01-04T14:00:00Z'));
    assert.equal(next.runAfter.toISOString(), '2026-01-05T00:00:00.000Z');

    const catchup = timetable.nextRunInfo(last, restriction('2026-01-04T14:00:00Z', true));
    assert.equal(catchup.runAfter.toISOString(), '2026-01-02T12:00:00.000Z');
  });
}

test('multiple cron triggers preserve local times across a daylight saving change', () => {
  const intervalMs = 86_400_000;
  const timetable = new MultipleCronTriggerTimetable(['0 0 * * *', '0 12 * * *'], {
    timezone: 'Europe/Berlin', intervalMs,
  });
  const last = previous('2026-03-28T23:00:00Z', intervalMs);
  const next = timetable.nextRunInfo(last, restriction('2026-03-29T08:00:00Z'));
  assert.equal(next.runAfter.toISOString(), '2026-03-29T10:00:00.000Z');
  const following = timetable.nextRunInfo(next, restriction('2026-03-29T11:00:00Z'));
  assert.equal(following.runAfter.toISOString(), '2026-03-29T22:00:00.000Z');
});

for (const year of [1960, 2026]) {
  test(`multiple cron triggers prioritize due runs in ${year}`, () => {
    const timetable = new MultipleCronTriggerTimetable(['0 0 * * *', '0 12 * * *']);
    const last = previous(`${year}-01-01T12:00:00Z`, 0);
    const next = timetable.nextRunInfo(last, {
      earliest: date(`${year}-01-01T00:00:00Z`), latest: null, catchup: false,
      now: date(`${year}-01-02T10:00:00Z`),
    });
    assert.equal(next.runAfter.toISOString(), `${year}-01-02T00:00:00.000Z`);
  });
}
