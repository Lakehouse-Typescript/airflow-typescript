import assert from 'node:assert/strict';
import test from 'node:test';
import { createSqliteMetadataStore, CronDataIntervalTimetable, DAG, EventsTimetable, LocalExecutor, SchedulerService, task }
  from '../dist/index.js';

test('republishing resets the scheduling cursor only when the timetable changes', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const makeDag = (schedule, description) => new DAG({ dagId: 'schedule_cursor', schedule, description,
    startDate: new Date('2026-01-01T00:00:00Z'), catchup: true, isPausedUponCreation: false,
    tasks: [task('work', () => 1)] });
  const cursor = () => store.db.selectFrom('dags').select('time_schedule_cursor_at')
    .where('dag_id', '=', 'schedule_cursor').executeTakeFirstOrThrow();
  const previous = '2026-01-03T00:00:00.000Z';
  try {
    const original = makeDag('@daily', 'Original').toDefinition();
    await store.saveDagDefinition(original);
    await store.db.updateTable('dags').set({ time_schedule_cursor_at: previous })
      .where('dag_id', '=', 'schedule_cursor').execute();
    await store.saveDagDefinition(makeDag('@daily', 'Updated').toDefinition());
    assert.equal((await cursor()).time_schedule_cursor_at, previous);
    const updated = makeDag('@hourly', 'Updated').toDefinition();
    await store.saveDagDefinition(updated);
    assert.equal((await cursor()).time_schedule_cursor_at, null);
    const now = new Date(previous);
    assert.equal(await store.getTimeScheduleCursor(original, now), null);
    assert.equal((await store.getTimeScheduleCursor(updated, now)).evaluatedAt.getTime(), now.getTime());
  } finally { await store.close(); }
});

test('event scheduling resumes from its saved cursor after a scheduler restart', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const date = (day) => new Date(Date.UTC(2026, 0, day));
  const dag = new DAG({ dagId: 'event_cursor', schedule: new EventsTimetable([1, 2, 3, 4].map(date)),
    catchup: false, isPausedUponCreation: false, maxActiveRuns: 10, tasks: [task('work', () => 1)] });
  const errors = [];
  const createScheduler = () => new SchedulerService({ dags: [dag], metadataStore: store,
    onError: (error) => errors.push(error) });
  const first = createScheduler();
  const replacement = createScheduler();
  const scheduled = async () => (await store.listDagRuns(dag.dagId))
    .map((run) => +run.logicalDate).sort((a, b) => a - b);
  try {
    await first.runOnce(date(2));
    await first.stop();
    assert.deepEqual(await scheduled(), [+date(2)]);
    await replacement.runOnce(date(4));
    assert.deepEqual(await scheduled(), [+date(2), +date(3)]);
    await replacement.runOnce(date(4));
    await replacement.runOnce(date(5));
    await replacement.stop();
    assert.deepEqual(await scheduled(), [+date(2), +date(3), +date(4)]);
    assert.deepEqual(errors, []);
  } finally { await first.stop(); await replacement.stop(); await store.close(); }
});

test('deleting an automated run refreshes the schedule preview while manual deletion preserves it', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const now = new Date('2026-01-04T12:00:00Z');
  const dag = new DAG({ dagId: 'delete_schedule', schedule: new CronDataIntervalTimetable('@daily'),
    startDate: new Date('2026-01-01T00:00:00Z'), catchup: true, isPausedUponCreation: false,
    tasks: [task('work', () => 1)] });
  const scheduler = new SchedulerService({ dags: [dag], metadataStore: store });
  const preview = async () => (await store.db.selectFrom('dags').select('next_run_info_json')
    .where('dag_id', '=', dag.dagId).executeTakeFirstOrThrow()).next_run_info_json;
  try {
    await scheduler.runOnce(now);
    await scheduler.stop();
    const scheduled = (await store.listDagRuns(dag.dagId)).find((run) => run.runType === 'scheduled');
    assert.ok(scheduled);
    await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'manual' });
    await store.refreshDagSchedulePreview(dag, now);
    const original = await preview();
    assert.ok(original);
    assert.equal(await store.deleteDagRun(dag.dagId, 'manual'), 'deleted');
    assert.equal(await preview(), original);
    assert.equal(await store.deleteDagRun(dag.dagId, scheduled.runId), 'deleted');
    assert.equal(await preview(), null);
    await store.refreshDagSchedulePreview(dag, now);
    assert.ok(await preview());
  } finally {
    await scheduler.stop();
    await store.close();
  }
});
