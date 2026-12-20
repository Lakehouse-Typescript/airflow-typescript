import assert from 'node:assert/strict';
import test from 'node:test';
import {
  CronTriggerTimetable, DAG, DeltaDataIntervalTimetable, OnceTimetable,
  planBackfillRuns, registerTimetable, task,
} from '../dist/index.js';
import { logicalDateRestriction } from '../dist/backfill.js';

const date = (day) => new Date(Date.UTC(2026, 0, day));
const definition = (schedule) => new DAG({ dagId: 'backfill_bounds', schedule,
  startDate: date(1), tasks: [task('work', () => 1)] }).toDefinition();
const plan = (dag, from = date(1), to = date(3), now = date(10)) =>
  planBackfillRuns(dag, from, to, false, now);

test('backfill windows validate dates and schedules before generating runs', () => {
  const dag = definition(new DeltaDataIntervalTimetable(86_400_000));
  for (const args of [
    [dag, new Date(NaN), date(3), date(10)],
    [dag, date(1), new Date(NaN), date(10)],
    [dag, date(1), date(3), new Date(NaN)],
  ]) assert.throws(() => plan(...args), /valid Date/);
  assert.throws(() => plan(dag, date(3), date(1)), /at or before/);
  assert.throws(() => plan(dag, date(10), date(11)), /future dates/);
  assert.throws(() => plan(definition(null)), /time-based DAG schedule/);
  assert.throws(() => plan(definition(new OnceTimetable())), /time-based DAG schedule/);
  assert.deepEqual(plan({ ...dag, endDate: date(1).toISOString() }, date(2), date(3)), []);
  assert.throws(() => plan({ ...dag, allowedRunTypes: ['manual'] }), /does not allow backfill/);
});

test('calendar trigger bounds handle the end of the supported date range', () => {
  const timetable = new CronTriggerTimetable('@daily', { interval: { months: 1 } });
  const last = new Date(8_640_000_000_000_000);
  const nearLast = new Date(last.getTime() - 1);
  assert.equal(logicalDateRestriction(timetable, nearLast, last, last, null, null), null);
});

test('trigger backfills wait until the shifted run time has arrived', () => {
  const schedule = new CronTriggerTimetable('@daily', { intervalMs: 86_400_000 });
  const now = date(10);
  assert.deepEqual(plan(definition(schedule), new Date(+now - 7_200_000), new Date(+now - 3_600_000), now), []);
});

class StalledTimetable {
  timetableType = 'test.stalled';
  description = 'Stalled schedule';
  periodic = true;
  serialize() { return {}; }
  nextRunInfo() {
    return { logicalDate: date(1), dataInterval: { start: date(1), end: date(2) }, runAfter: date(2) };
  }
}

class PartitionTimetable {
  timetableType = 'test.partitions';
  description = 'Partition schedule';
  periodic = true;
  partitioned = true;
  constructor(mode) { this.mode = mode; }
  serialize() { return { mode: this.mode }; }
  nextRunInfo() { return null; }
  *iterPartitionRunInfos() {
    const info = { logicalDate: null, dataInterval: null, runAfter: date(2) };
    if (this.mode === 'missing') { yield info; return; }
    yield { ...info, partitionKey: 'day' };
    yield { ...info, partitionKey: 'day' };
  }
}

test('backfills reject stalled and duplicate custom timetable output', () => {
  registerTimetable('test.stalled', () => new StalledTimetable());
  registerTimetable('test.partitions', ({ mode }) => new PartitionTimetable(mode));
  assert.throws(() => plan(definition(new StalledTimetable())), /did not advance/);
  assert.throws(() => plan(definition(new PartitionTimetable('missing'))), /requires partition keys/);
  assert.throws(() => plan(definition(new PartitionTimetable('duplicate'))), /duplicate partition/);
});
