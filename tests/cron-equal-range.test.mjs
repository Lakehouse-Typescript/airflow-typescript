import assert from 'node:assert/strict';
import test from 'node:test';
import { CronTriggerTimetable } from '../dist/index.js';

test('equal cron range bounds follow the full field cycle', () => {
  const cases = [
    ['0 0 1 1-1/3 *', '0 0 1 */3 *'],
    ['0 0 * * 1-1/2', '0 0 * * */2'],
    ['0 0 1 1 * 0 2026-2026/5', '0 0 1 1 * 0 */5'],
  ];
  const now = new Date('2025-01-01T00:00:00Z');
  const restriction = { earliest: now, latest: null, now, catchup: true };
  for (const [equal, wildcard] of cases) {
    const schedules = [equal, wildcard].map((expression) => new CronTriggerTimetable(expression));
    let previous = [null, null];
    for (let i = 0; i < 4; i++) {
      previous = schedules.map((schedule, index) => schedule.nextRunInfo(previous[index], restriction));
      assert.equal(previous[0]?.runAfter.getTime(), previous[1]?.runAfter.getTime(), equal);
    }
  }
});
