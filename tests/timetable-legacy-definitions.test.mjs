import assert from 'node:assert/strict';
import test from 'node:test';
import { CronPartitionTimetable, CronTriggerTimetable, DAG, MultipleCronTriggerTimetable, planBackfillRuns, task } from '../dist/index.js';
import { deserializeTimetable, inferTimetableDefinition, serializeTimetable } from '../dist/timetable/serialization.js';

test('legacy schedules recover their timetable definitions', () => {
  const cron = (expression) => ({ type: 'cron_trigger', expression, timezone: 'UTC', intervalMs: 0, runImmediately: false });
  const cases = [
    ['@once', null, { type: 'once' }],
    ['@continuous', null, { type: 'continuous' }],
    ['0 0 * * *', 'Once, as soon as possible', cron('0 0 * * *')],
    [null, 'Cron data intervals: 0 0 * * *', { type: 'cron_data_interval', expression: '0 0 * * *', timezone: 'UTC' }],
    [null, 'Cron trigger: 0 12 * * *', cron('0 12 * * *')],
    [null, 'Once, as soon as possible', { type: 'once' }],
    [null, 'As frequently as possible, with one active run', { type: 'continuous' }],
    [null, 'Unscheduled', null],
  ];
  for (const [schedule, description, expected] of cases) {
    assert.deepEqual(inferTimetableDefinition(schedule, description, 'UTC'), expected);
  }

  const dag = new DAG({ dagId: 'legacy', schedule: '@daily', startDate: new Date('2026-01-01T00:00:00Z'),
    tasks: [task('work', () => 1)] });
  const definition = { ...dag.toDefinition(), timetableDefinition: null, schedule: null,
    scheduleDescription: 'Cron data intervals: 0 0 * * *' };
  const runs = planBackfillRuns(definition, new Date('2026-01-01T00:00:00Z'), new Date('2026-01-02T00:00:00Z'),
    false, new Date('2026-01-05T00:00:00Z'));
  assert.deepEqual(runs.map((run) => run.logicalDate.toISOString()),
    ['2026-01-01T00:00:00.000Z', '2026-01-02T00:00:00.000Z']);
});

test('cron timetables retain calendar intervals when stored', () => {
  for (const schedule of [
    new CronTriggerTimetable('@daily', { interval: { months: 1 } }),
    new MultipleCronTriggerTimetable(['@daily', '0 12 * * *'], { interval: { months: 1 } }),
    new CronPartitionTimetable('@daily', { interval: { months: 1 } }),
  ]) {
    const stored = serializeTimetable(schedule);
    assert.equal(stored.intervalMs, null);
    assert.deepEqual(serializeTimetable(deserializeTimetable(stored)), stored);
  }
  assert.throws(() => deserializeTimetable({ type: 'delta_data_interval', timezone: 'UTC', delta: { type: 'unknown' } }),
    /Unsupported stored delta duration/);
  assert.throws(() => deserializeTimetable({ type: 'partitioned_asset' }), /require an asset schedule/);
  assert.throws(() => serializeTimetable({ nextRunInfo() {} }), /Custom timetables/);
});
