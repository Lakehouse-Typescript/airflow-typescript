import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import {
  AirflowApiServer, CronPartitionTimetable, CronTriggerTimetable, DAG, DeltaDataIntervalTimetable,
  DeltaTriggerTimetable, LocalExecutor, MultipleCronTriggerTimetable, createPostgresMetadataStore,
  createSqliteMetadataStore, planBackfillRuns, task,
} from '../dist/index.js';
import { logicalDateRestriction } from '../dist/backfill.js';

const day = 86_400_000;
const date = (dayOfMonth) => new Date(`2026-01-${String(dayOfMonth).padStart(2, '0')}T00:00:00Z`);
const definition = (schedule, startDate = date(1), endDate = undefined) => new DAG({
  dagId: 'backfill_schedule', schedule, startDate, endDate, tasks: [task('work', () => 1)],
}).toDefinition();
const plan = (schedule, from, to, start, end) => planBackfillRuns(
  definition(schedule, start, end), from, to, false, date(20),
);

test('calendar cron backfill bounds include dates clamped at month end', () => {
  const schedule = new CronTriggerTimetable('@daily', { interval: { months: 1 } });
  const bounds = (value) => {
    const date = new Date(value);
    const range = logicalDateRestriction(schedule, date, date, new Date('2025-06-01T00:00:00Z'), null, null);
    return [range.earliest.toISOString(), range.latest.toISOString()];
  };
  assert.deepEqual(bounds('2025-01-31T12:00:00Z'),
    ['2025-02-28T12:00:00.000Z', '2025-02-28T23:59:59.999Z']);
  assert.deepEqual(bounds('2025-02-28T12:00:00Z'),
    ['2025-03-28T12:00:00.000Z', '2025-03-31T12:00:00.000Z']);
  assert.deepEqual(bounds('2025-02-27T12:00:00Z'),
    ['2025-03-27T12:00:00.000Z', '2025-03-27T12:00:00.000Z']);
});

test('cron trigger backfills include logical dates after shifting by the interval', () => {
  for (const schedule of [
    new CronTriggerTimetable('@daily', { intervalMs: 2 * day }),
    new MultipleCronTriggerTimetable(['@daily', '0 0 * * *'], { intervalMs: 2 * day }),
  ]) {
    const runs = plan(schedule, date(1), date(3));
    assert.deepEqual(runs.map((run) => run.logicalDate.getTime()), [1, 2, 3].map((n) => +date(n)));
    assert.deepEqual(runs.map((run) => run.runAfter.getTime()), [3, 4, 5].map((n) => +date(n)));
    assert.deepEqual(plan(schedule, date(1), date(3), date(1), date(4)).map((run) => +run.logicalDate),
      [1, 2].map((n) => +date(n)));
  }
});

test('delta backfills keep the original cadence when the window starts between ticks', () => {
  const data = plan(new DeltaDataIntervalTimetable(2 * day), date(2), date(6));
  assert.deepEqual(data.map((run) => +run.logicalDate), [3, 5].map((n) => +date(n)));
  const trigger = plan(new DeltaTriggerTimetable(2 * day, { interval: 3 * day }), date(1), date(4));
  assert.deepEqual(trigger.map((run) => +run.logicalDate), [2, 4].map((n) => +date(n)));
  assert.deepEqual(trigger.map((run) => +run.runAfter), [5, 7].map((n) => +date(n)));
});

test('calendar backfills preserve clamped boundaries from the DAG start', () => {
  const schedule = new DeltaDataIntervalTimetable({ months: 1 });
  const runs = planBackfillRuns(
    definition(schedule, new Date('2024-01-31T00:00:00Z')),
    new Date('2024-02-28T00:00:00Z'), new Date('2024-04-30T00:00:00Z'), false,
    new Date('2024-06-01T00:00:00Z'),
  );
  assert.deepEqual(runs.map((run) => run.logicalDate.toISOString()), [
    '2024-02-29T00:00:00.000Z', '2024-03-29T00:00:00.000Z', '2024-04-29T00:00:00.000Z',
  ]);
});

test('cron partition backfills use partition dates with positive and negative offsets', () => {
  for (const offset of [-1, 1]) {
    const runs = plan(new CronPartitionTimetable('@daily', { runOffset: offset }), date(3), date(4));
    assert.deepEqual(runs.map((run) => +run.partitionDate), [3, 4].map((n) => +date(n)));
    assert.deepEqual(runs.map((run) => +run.runAfter), [3, 4].map((n) => +date(n)));
  }
});

test('backfills exclude intervals that have not ended and support reverse order', () => {
  const dag = definition(new DeltaDataIntervalTimetable(day));
  const runs = planBackfillRuns(dag, date(1), date(5), true, date(4));
  assert.deepEqual(runs.map((run) => +run.logicalDate), [2, 1].map((n) => +date(n)));
});

test('calendar trigger intervals can share a logical date at month end', () => {
  const dag = definition(new DeltaTriggerTimetable(day / 2, { interval: { months: 1 } }),
    new Date('2025-01-01T00:00:00Z'));
  const runs = planBackfillRuns(
    dag, new Date('2025-02-28T12:00:00Z'), new Date('2025-02-28T12:00:00Z'), false,
    new Date('2025-05-01T00:00:00Z'),
  );
  assert.equal(runs.length, 1);
  assert.equal(runs[0].logicalDate.toISOString(), '2025-02-28T12:00:00.000Z');
  assert.equal(runs[0].runAfter.toISOString(), '2025-03-28T12:00:00.000Z');
});

test('backfill dates match the schedule generated from the DAG start', () => {
  const schedules = [
    new CronTriggerTimetable('0 6 * * *', { intervalMs: 3 * day }),
    new MultipleCronTriggerTimetable(['0 0 * * *', '0 12 * * *'], { intervalMs: day }),
    new CronPartitionTimetable('0 0 * * *', { runOffset: -2 }),
    new DeltaDataIntervalTimetable(2 * day),
    new DeltaTriggerTimetable(2 * day, { interval: 3 * day }),
  ];
  const now = date(15);
  const from = date(3);
  const to = date(8);
  for (const schedule of schedules) {
    const dag = definition(schedule);
    const expected = [];
    let cursor = null;
    for (let step = 0; step < 100; step += 1) {
      const next = schedule.nextRunInfo(cursor, { earliest: date(1), latest: null, catchup: true, now });
      if (next === null || next.runAfter >= now) break;
      const selected = next.partitionDate ?? next.logicalDate;
      if (selected >= from && selected <= to) expected.push(+selected);
      cursor = next;
    }
    const actual = planBackfillRuns(dag, from, to, false, now)
      .map((run) => +(run.partitionDate ?? run.logicalDate));
    assert.deepEqual(actual, expected, schedule.description);
  }
});

for (const dialect of ['sqlite', 'postgres']) {
  test(`${dialect} reprocesses an existing run while preserving its attempt history`, {
    skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL,
  }, async () => {
    const store = dialect === 'sqlite' ? createSqliteMetadataStore(':memory:')
      : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
    const ids = [false, true].map(() => 'reprocess_' + randomUUID());
    try {
      for (const [index, latest] of [false, true].entries()) {
        const dagId = ids[index];
        const work = task('work', ({ xcom }) => { xcom.push('value', 'old'); return 'old'; });
        const original = new DAG({ dagId, startDate: date(1), schedule: '@daily', tasks: [work] });
        const executor = new LocalExecutor({ metadataStore: store });
        await executor.run(original, { runId: 'original', runType: 'scheduled', logicalDate: date(1), params: { value: 7 },
          runAfter: date(2), dataInterval: { start: date(1), end: date(2) } });
        const firstVersion = await store.getDagVersion(dagId, 1);
        const updated = new DAG({ dagId, description: 'Updated', startDate: date(1), schedule: '@daily',
          tasks: [task('work', () => 'new'), task('extra', () => 'extra')] });
        await store.saveDagDefinition(updated.toDefinition());
        const latestVersion = await store.getDagVersion(dagId, 2);
        const runs = planBackfillRuns(updated.toDefinition(), date(1), date(1), false, date(20));
        const backfill = await store.createBackfill({ dagId, fromDate: date(1), toDate: date(1),
          reprocessBehavior: 'completed', runOnLatestVersion: latest, ...(latest ? { dagRunConf: { value: 42 } } : {}) }, runs);
        const [slot] = (await store.listBackfillDagRunRecords(backfill.id)).items;
        assert.equal(slot.dagRunId, 'original');
        const record = await store.getDagRunRecord(dagId, 'original');
        assert.equal(record.backfillId, backfill.id);
        assert.equal(record.dagRun.runType, 'backfill');
        assert.equal(record.dagRun.state, 'queued');
        assert.equal(record.dagRun.createdDagVersionId, latest ? latestVersion.id : firstVersion.id);
        assert.deepEqual(record.conf, { value: latest ? 42 : 7 });
        assert.equal((await store.getTaskInstance(dagId, 'original', 'work', -1)).state, 'none');
        assert.equal((await store.getTaskInstanceAttempts(dagId, 'original', 'work')).length, 1);
        assert.deepEqual(await store.listXComRecords(dagId, 'original'), []);
        const result = await executor.runPersisted(latest ? updated : original, record);
        assert.equal(result.dagRun.state, 'success');
        assert.equal((await store.getTaskInstanceAttempts(dagId, 'original', 'work')).length, 2);
        assert.equal(result.taskInstances.some((instance) => instance.taskId === 'extra'), latest);
        await store.reconcileBackfillStates();
        assert.equal((await store.getBackfillRecord(backfill.id)).state, 'completed');
      }
    } finally {
      try { for (const id of ids) await store.deleteDagDefinition(id); } finally { await store.close(); }
    }
  });

  test(`${dialect} validates backfills for tasks depending on past runs`, {
    skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL,
  }, async () => {
    const store = dialect === 'sqlite' ? createSqliteMetadataStore(':memory:')
      : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
    const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
    const dagId = 'past_backfill_' + randomUUID();
    const dag = new DAG({ dagId, startDate: date(1), schedule: new DeltaDataIntervalTimetable(day),
      tasks: [task('work', () => 1, { waitForDownstream: true })] });
    try {
      await store.saveDagDefinition(dag.toDefinition());
      assert.throws(() => planBackfillRuns(dag.toDefinition(), date(1), date(3), true, date(20), 'failed'), /backwards/);
      assert.throws(() => planBackfillRuns(dag.toDefinition(), date(1), date(3), false, date(20)), /reprocessing/);
      const runs = planBackfillRuns(dag.toDefinition(), date(1), date(3), false, date(20), 'failed');
      await assert.rejects(store.createBackfill({ dagId, fromDate: date(1), toDate: date(3), runBackwards: true,
        reprocessBehavior: 'failed' }, runs), /backwards/);
      await assert.rejects(store.createBackfill({ dagId, fromDate: date(1), toDate: date(3) }, runs), /reprocessing/);
      for (const route of ['/api/v2/backfills/dry_run', '/api/v2/backfills']) {
        const response = await api.app.inject({ method: 'POST', url: route, headers: { authorization: 'Bearer test' },
          body: { dag_id: dagId, from_date: date(1).toISOString(), to_date: date(3).toISOString() } });
        assert.equal(response.statusCode, 400, response.body);
      }
      const response = await api.app.inject({ method: 'POST', url: '/api/v2/backfills/dry_run',
        headers: { authorization: 'Bearer test' }, body: { dag_id: dagId, from_date: date(1).toISOString(),
          to_date: date(3).toISOString(), reprocess_behavior: 'completed' } });
      assert.equal(response.statusCode, 200, response.body);
      assert.equal(response.json().total_entries, 3);
    } finally {
      await api.close();
      try { await store.deleteDagDefinition(dagId); } finally { await store.close(); }
    }
  });

  test(`${dialect} preserves the prior DAG version when backfilling an unbundled run`, {
    skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL,
  }, async () => {
    const store = dialect === 'sqlite' ? createSqliteMetadataStore(':memory:')
      : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
    const ids = [false, true].map(() => 'version_backfill_' + randomUUID());
    try {
      for (const [index, latest] of [false, true].entries()) {
        const dagId = ids[index];
        const make = (description) => new DAG({ dagId, description, startDate: date(1),
          schedule: new DeltaDataIntervalTimetable(day), tasks: [task('work', () => 1)] });
        const original = make('original');
        await store.saveDagDefinition(original.toDefinition());
        const first = await store.getDagVersion(dagId, 1);
        const runs = planBackfillRuns(original.toDefinition(), date(1), date(1), false, date(20));
        const run = runs[0];
        await store.createDagRun({ dagId, runId: 'old', runType: 'scheduled', state: 'failed', queuedAt: date(10),
          logicalDate: run.logicalDate, partitionKey: null, partitionDate: null,
          dataIntervalStart: run.dataInterval.start, dataIntervalEnd: run.dataInterval.end,
          runAfter: run.runAfter, startDate: null, endDate: date(10) },
        { type: 'dag_run_state', dagId, runId: 'old', state: 'failed', timestamp: date(10) }, {});
        await store.saveDagDefinition(make('updated').toDefinition());
        const second = await store.getDagVersion(dagId, 2);
        const backfill = await store.createBackfill({ dagId, fromDate: date(1), toDate: date(1),
          reprocessBehavior: 'failed', runOnLatestVersion: latest }, runs);
        const [slot] = (await store.listBackfillDagRunRecords(backfill.id)).items;
        assert.equal((await store.getDagRun(dagId, slot.dagRunId)).createdDagVersionId, latest ? second.id : first.id);
      }
    } finally {
      try { for (const id of ids) await store.deleteDagDefinition(id); } finally { await store.close(); }
    }
  });

  test(`${dialect} previews the same eligible runs that backfill creation queues`, {
    skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL,
  }, async () => {
    const store = dialect === 'sqlite' ? createSqliteMetadataStore(':memory:')
      : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
    const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
    const ids = ['none', 'failed', 'completed'].map((behavior) => `preview_${behavior}_${randomUUID()}`);
    try {
      for (const [index, behavior] of ['none', 'failed', 'completed'].entries()) {
        const dag = new DAG({ dagId: ids[index], schedule: new DeltaDataIntervalTimetable(day),
          startDate: date(1), tasks: [task('work', () => 1)] });
        await store.saveDagDefinition(dag.toDefinition());
        const runs = planBackfillRuns(dag.toDefinition(), date(1), date(6), false, date(20));
        const addRun = async (runInfo, runId, state, queuedAt) => {
          await store.createDagRun({
            dagId: ids[index], runId, runType: 'scheduled', state, queuedAt,
            logicalDate: runInfo.logicalDate, partitionKey: null, partitionDate: null,
            dataIntervalStart: runInfo.dataInterval.start, dataIntervalEnd: runInfo.dataInterval.end,
            runAfter: runInfo.runAfter, startDate: null, endDate: null,
          }, { type: 'dag_run_state', dagId: ids[index], runId, state, timestamp: queuedAt }, {});
        };
        for (const [i, state] of ['success', 'failed', 'running', 'queued'].entries()) {
          await addRun(runs[i], `existing_${i}`, state, date(10));
        }
        await addRun(runs[4], 'older_failed', 'failed', date(9));
        await addRun(runs[4], 'newer_success', 'success', date(10));
        const preview = await store.previewBackfill(ids[index], runs, behavior);
        const expected = behavior === 'none' ? [6] : behavior === 'failed' ? [2, 6] : [1, 2, 5, 6];
        assert.deepEqual(preview.map((run) => run.logicalDate.getUTCDate()), expected);
        const response = await api.app.inject({ method: 'POST', url: '/api/v2/backfills/dry_run',
          headers: { authorization: 'Bearer test' }, body: { dag_id: ids[index], from_date: date(1).toISOString(),
            to_date: date(6).toISOString(), reprocess_behavior: behavior } });
        assert.equal(response.statusCode, 200, response.body);
        assert.deepEqual(response.json().backfills.map((run) => new Date(run.logical_date).getUTCDate()), expected);
        assert.equal(response.json().total_entries, expected.length);
        const backfill = await store.createBackfill({ dagId: ids[index], fromDate: date(1), toDate: date(6),
          reprocessBehavior: behavior }, runs);
        const slots = (await store.listBackfillDagRunRecords(backfill.id)).items;
        assert.deepEqual(slots.filter((slot) => slot.exceptionReason === null)
          .map((slot) => slot.logicalDate.getUTCDate()), expected);
      }
    } finally {
      await api.close();
      try { for (const id of ids) await store.deleteDagDefinition(id); } finally { await store.close(); }
    }
  });

  test(`${dialect} reprocesses partition backfills by partition key`, {
    skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL,
  }, async () => {
    const store = dialect === 'sqlite'
      ? createSqliteMetadataStore(':memory:')
      : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
    const dagId = 'partition_backfill_' + randomUUID();
    const dag = new DAG({
      dagId, startDate: date(1), tasks: [task('work', () => 1)],
      schedule: new CronPartitionTimetable('@daily', { runOffset: -1, intervalMs: 2 * day }),
    });
    const runs = planBackfillRuns(dag.toDefinition(), date(3), date(3), false, date(20));
    const run = runs[0];
    try {
      await store.saveDagDefinition(dag.toDefinition());
      const timestamp = date(10);
      await store.createDagRun({
        dagId, runId: 'existing', runType: 'scheduled', state: 'failed', queuedAt: timestamp,
        logicalDate: run.logicalDate, partitionKey: 'previous_format', partitionDate: run.partitionDate,
        dataIntervalStart: run.dataInterval?.start ?? null, dataIntervalEnd: run.dataInterval?.end ?? null,
        runAfter: run.runAfter, startDate: null, endDate: timestamp,
      }, { type: 'dag_run_state', dagId, runId: 'existing', state: 'failed', timestamp }, {});
      const options = { dagId, fromDate: date(3), toDate: date(3) };
      assert.deepEqual(await store.previewBackfill(dagId, runs, 'none'), []);
      assert.deepEqual(await store.previewBackfill(dagId, runs, 'failed'), runs);
      const keyOnly = { ...run, partitionKey: 'previous_format', partitionDate: null };
      assert.deepEqual(await store.previewBackfill(dagId, [keyOnly], 'none'), []);
      assert.deepEqual(await store.previewBackfill(dagId, [keyOnly], 'failed'), [keyOnly]);
      const missing = await store.createBackfill({ ...options, reprocessBehavior: 'none' }, runs);
      assert.equal(missing.state, 'completed');
      const skipped = await store.listBackfillDagRunRecords(missing.id);
      assert.equal(skipped.items[0].exceptionReason, 'already exists');
      const retry = await store.createBackfill({ ...options, reprocessBehavior: 'failed' }, runs);
      assert.equal(retry.state, 'active');
      const created = await store.listBackfillDagRunRecords(retry.id);
      assert.equal(created.items[0].dagRunState, 'queued');
      assert.notEqual(created.items[0].dagRunId, 'existing');
      assert.equal((await store.getDagRun(dagId, 'existing')).state, 'failed');
      assert.equal(created.items[0].partitionKey, run.partitionKey);
    } finally {
      try { await store.deleteDagDefinition(dagId); } finally { await store.close(); }
    }
  });
}
