import assert from 'node:assert/strict';
import test from 'node:test';
import { AirflowApiServer, DAG, LocalExecutor, SchedulePlanner, SchedulerService, createSqliteMetadataStore, task } from '../dist/index.js';
import { deserializeDAGDefinition } from '../dist/dag-serialization.js';

const date = (day) => new Date(`2026-01-${String(day).padStart(2, '0')}T00:00:00Z`);
const iso = (day) => date(day).toISOString();

test('task dates validate, inherit, clamp and survive serialization', () => {
  for (const key of ['startDate', 'endDate']) {
    for (const value of ['2026-01-01', new Date(NaN), 123]) {
      assert.throws(() => task('invalid', () => 1, { [key]: value }), /valid Date/);
    }
  }
  const input = date(3);
  const inherited = task('inherited', () => 1);
  const explicit = task('explicit', () => 2, { startDate: input, endDate: date(20) });
  input.setUTCDate(9);
  const dag = new DAG({
    dagId: 'date_bounds', tasks: [inherited, explicit], startDate: date(2), endDate: date(12),
    defaultArgs: { startDate: date(1), endDate: date(10) },
  });
  assert.equal(inherited.startDate.toISOString(), iso(2));
  assert.equal(inherited.endDate.toISOString(), iso(10));
  assert.equal(explicit.startDate.toISOString(), iso(3));
  assert.equal(explicit.endDate.toISOString(), iso(12));
  explicit.startDate.setUTCDate(8);
  assert.equal(explicit.startDate.toISOString(), iso(3));
  const definition = JSON.parse(JSON.stringify(dag.toDefinition()));
  const restored = deserializeDAGDefinition(definition).toDefinition();
  assert.deepEqual(JSON.parse(JSON.stringify(restored)), definition);
  assert.equal(definition.defaultArgs.startDate, iso(1));
});

test('scheduling uses the earliest task start and the latest bounded end', () => {
  const planner = new SchedulePlanner();
  const schedule = '0 0 * * *';
  const bounded = new DAG({ dagId: 'bounded', schedule, catchup: true, tasks: [
    task('first', () => 1, { startDate: date(3), endDate: date(5) }),
    task('second', () => 2, { startDate: date(4), endDate: date(7) }),
  ] });
  const runs = planner.planDueRuns(bounded, null, date(20));
  assert.deepEqual(runs.map((run) => run.logicalDate.toISOString()), [3, 4, 5, 6, 7].map(iso));
  const open = new DAG({ dagId: 'open', schedule, catchup: true, tasks: [
    task('bounded', () => 1, { startDate: date(3), endDate: date(5) }),
    task('open', () => 2),
  ] });
  assert.equal(planner.planDueRuns(open, null, date(9)).length, 7);
  const defaults = new DAG({ dagId: 'default_start', schedule, catchup: true, tasks: [task('work', () => 1)],
    defaultArgs: { startDate: date(4) } });
  assert.equal(defaults.startDate.toISOString(), iso(4));
  assert.equal(planner.nextRunInfo(defaults, null, date(10)).logicalDate.toISOString(), iso(4));
});

test('scheduler and task API use the persisted task date bounds', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const dag = new DAG({ dagId: 'stored_dates', schedule: '0 0 * * *', catchup: true,
    isPausedUponCreation: false, tasks: [task('work', () => 42, { startDate: date(3), endDate: date(4) })] });
  const errors = [];
  const scheduler = new SchedulerService({ dags: [dag], metadataStore: store, onError: (error) => errors.push(error) });
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
  try {
    await scheduler.runOnce(date(6));
    await scheduler.stop();
    assert.deepEqual(errors, []);
    const runs = await store.listDagRuns(dag.dagId);
    assert.deepEqual(runs.map((run) => run.logicalDate.toISOString()).sort(), [iso(3), iso(4)]);
    assert.ok(runs.every((run) => run.state === 'success'));
    const response = await api.app.inject({ method: 'GET', url: '/api/v2/dags/stored_dates/tasks/work',
      headers: { authorization: 'Bearer test' } });
    assert.equal(response.statusCode, 200, response.body);
    assert.equal(response.json().start_date, iso(3));
    assert.equal(response.json().end_date, iso(4));
  } finally {
    await scheduler.stop();
    await api.close();
    await store.close();
  }
});

for (const persisted of [false, true]) {
  test(`task date windows are inclusive and backfills bypass them (${persisted ? 'stored' : 'local'})`, async () => {
    const store = persisted ? createSqliteMetadataStore(':memory:') : null;
    const executor = new LocalExecutor(store ? { metadataStore: store } : {});
    const calls = [];
    const dag = new DAG({ dagId: 'window', tasks: [
      task('windowed', ({ dagRun }) => { calls.push(dagRun.runId); }, { startDate: date(3), endDate: date(5) }),
    ] });
    try {
      for (const day of [2, 3, 4, 5, 6]) {
        const result = await executor.run(dag, { runId: `day-${day}`, runType: 'scheduled', logicalDate: date(day) });
        assert.equal(result.dagRun.state, 'success');
        assert.equal(result.taskInstances.length, day >= 3 && day <= 5 ? 1 : 0);
      }
      const backfill = await executor.run(dag, { runId: 'backfill', runType: 'backfill', logicalDate: date(1) });
      assert.equal(backfill.taskInstances.length, 1);
      const manual = await executor.run(dag, { runId: 'undated', runType: 'manual', logicalDate: null });
      assert.equal(manual.taskInstances.length, 1);
      assert.deepEqual(calls, ['day-3', 'day-4', 'day-5', 'backfill', 'undated']);
    } finally {
      await store?.close();
    }
  });

  test(`past dependency begins at the task start date (${persisted ? 'stored' : 'local'})`, async () => {
    const store = persisted ? createSqliteMetadataStore(':memory:') : null;
    const executor = new LocalExecutor(store ? { metadataStore: store } : {});
    const dag = new DAG({ dagId: 'first_task_date', catchup: true, tasks: [
      task('work', () => 42, { startDate: date(3), dependsOnPast: true }),
    ] });
    try {
      await executor.run(dag, { runId: 'before', runType: 'scheduled', logicalDate: date(2) });
      const result = await executor.run(dag, { runId: 'first', runType: 'scheduled', logicalDate: date(3) });
      assert.equal(result.taskInstances[0].result, 42);
    } finally {
      await store?.close();
    }
  });
}
