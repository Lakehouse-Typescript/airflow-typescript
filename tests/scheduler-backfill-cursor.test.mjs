import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import {
  CronPartitionTimetable, DAG, DeltaDataIntervalTimetable, SchedulerService, createPostgresMetadataStore,
  createSqliteMetadataStore, planBackfillRuns, task,
} from '../dist/index.js';

const date = (day) => new Date(`2026-01-${String(day).padStart(2, '0')}T00:00:00Z`);

for (const dialect of ['sqlite', 'postgres']) {
  test(`${dialect} compares legacy scheduled partitions with backfills using the cron offset`, {
    skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL,
  }, async () => {
    const store = dialect === 'sqlite' ? createSqliteMetadataStore(':memory:')
      : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
    const ids = [];
    try {
      for (const [offset, expected] of [[2, 'scheduled'], [-2, 'backfill']]) {
        const dagId = 'partition_cursor_' + randomUUID();
        ids.push(dagId);
        const timetable = new CronPartitionTimetable('@daily', { runOffset: offset });
        const dag = new DAG({ dagId, schedule: timetable, tasks: [task('work', () => 1)] });
        await store.saveDagDefinition(dag.toDefinition(), new Date(), undefined, undefined, timetable);
        for (const [runId, runType, partitionDate] of [
          ['scheduled', 'scheduled', null], ['backfill', 'backfill', date(4 + Number(offset > 0) * 2)],
        ]) {
          await store.createDagRun({
            dagId, runId, runType, state: 'success', queuedAt: date(1), logicalDate: null,
            partitionKey: runId, partitionDate, dataIntervalStart: null, dataIntervalEnd: null,
            runAfter: runId === 'scheduled' ? date(5) : partitionDate, startDate: null, endDate: null,
          }, { type: 'dag_run_state', dagId, runId, state: 'success', timestamp: date(1) }, {});
        }
        assert.equal((await store.getLastAutomatedDagRun(dagId, true, timetable)).dagRun.runId, expected);
      }
    } finally {
      try { for (const id of ids) await store.deleteDagDefinition(id); } finally { await store.close(); }
    }
  });
}

for (const dialect of ['sqlite', 'postgres']) {
  test(`${dialect} schedules after the latest automated logical date, including backfills`, {
    skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL, timeout: 30_000,
  }, async () => {
    const store = dialect === 'sqlite' ? createSqliteMetadataStore(':memory:')
      : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
    const dagId = 'cursor_' + randomUUID();
    const dag = new DAG({
      dagId, schedule: new DeltaDataIntervalTimetable(86_400_000), startDate: date(1),
      catchup: true, isPausedUponCreation: false, maxActiveRuns: 10, tasks: [task('work', () => 1)],
    });
    const errors = [];
    const scheduler = new SchedulerService({ dags: [dag], metadataStore: store, onError: (error) => errors.push(error) });
    const seed = async (runId, runType, logicalDate, runAfter) => {
      const run = {
        dagId, runId, runType, state: 'success', queuedAt: date(1), logicalDate,
        partitionKey: null, partitionDate: null, dataIntervalStart: logicalDate,
        dataIntervalEnd: logicalDate === null ? null : new Date(+logicalDate + 86_400_000),
        runAfter, startDate: null, endDate: null,
      };
      await store.createDagRun(run, { type: 'dag_run_state', dagId, runId, state: 'success', timestamp: date(1) }, {});
    };
    try {
      await store.saveDagDefinition(dag.toDefinition());
      assert.equal(await store.getLastAutomatedDagRun(dagId), null);
      await seed('manual', 'manual', date(10), date(20));
      await seed('asset', 'asset_triggered', null, date(25));
      assert.equal(await store.getLastAutomatedDagRun(dagId), null);
      await seed('scheduled', 'scheduled', date(1), date(20));
      const runs = planBackfillRuns(dag.toDefinition(), date(2), date(3), false, date(10));
      await store.createBackfill({ dagId, fromDate: date(2), toDate: date(3) }, runs, date(10));
      const latest = await store.getLastAutomatedDagRun(dagId);
      assert.equal(latest.dagRun.runType, 'backfill');
      assert.equal(+latest.dagRun.logicalDate, +date(3));

      await scheduler.runOnce(date(5));
      await scheduler.stop();
      assert.deepEqual(errors, []);
      const scheduled = (await store.listDagRuns(dagId)).filter((run) => run.runType === 'scheduled');
      assert.deepEqual(scheduled.map((run) => +run.logicalDate).sort((a, b) => a - b), [+date(1), +date(4)]);
    } finally {
      await scheduler.stop();
      try { await store.deleteDagDefinition(dagId); } finally { await store.close(); }
    }
  });

  test(`${dialect} infers an interval for an automated run without one`, {
    skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL, timeout: 30_000,
  }, async () => {
    const store = dialect === 'sqlite' ? createSqliteMetadataStore(':memory:')
      : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
    const dagId = 'inferred_cursor_' + randomUUID();
    const references = [];
    class InspectingTimetable extends DeltaDataIntervalTimetable {
      nextRunInfo(previous, restriction) {
        if (previous !== null) references.push(previous);
        return super.nextRunInfo(previous, restriction);
      }
    }
    const dag = new DAG({
      dagId, schedule: new InspectingTimetable(86_400_000), startDate: date(1),
      catchup: true, isPausedUponCreation: false, tasks: [task('work', () => 1)],
    });
    const errors = [];
    const scheduler = new SchedulerService({ dags: [dag], metadataStore: store, onError: (error) => errors.push(error) });
    try {
      await store.saveDagDefinition(dag.toDefinition());
      await store.createDagRun({
        dagId, runId: 'legacy', runType: 'scheduled', state: 'success', queuedAt: date(4),
        logicalDate: date(2), partitionKey: null, partitionDate: null,
        dataIntervalStart: null, dataIntervalEnd: null, runAfter: date(4), startDate: null, endDate: null,
      }, { type: 'dag_run_state', dagId, runId: 'legacy', state: 'success', timestamp: date(4) }, {});
      await scheduler.runOnce(date(5));
      await scheduler.stop();
      assert.deepEqual(errors, []);
      assert.equal(+references[0].logicalDate, +date(3));
      assert.equal(+references[0].dataInterval.start, +date(3));
      const scheduled = (await store.listDagRuns(dagId)).filter((run) => run.runType === 'scheduled' && run.runId !== 'legacy');
      assert.deepEqual(scheduled.map((run) => +run.logicalDate), [+date(4)]);
    } finally {
      await scheduler.stop();
      try { await store.deleteDagDefinition(dagId); } finally { await store.close(); }
    }
  });
}
