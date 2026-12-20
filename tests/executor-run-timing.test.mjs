import assert from 'node:assert/strict';
import test from 'node:test';
import { CronPartitionTimetable, DAG, LocalExecutor, task } from '../dist/index.js';

const date = (day) => new Date(`2026-01-0${day}T00:00:00Z`);

test('scheduled execution preserves timetable dates and partition keys', async () => {
  const executor = new LocalExecutor();
  const dag = new DAG({ dagId: 'scheduled', schedule: '@daily', tasks: [task('work', ({ logicalDate }) => logicalDate)] });
  const info = { runAfter: date(2), logicalDate: date(1), dataInterval: { start: date(1), end: date(2) } };
  const generated = await executor.runScheduled(dag, info);
  assert.equal(generated.dagRun.runType, 'scheduled');
  assert.match(generated.dagRun.runId, /^scheduled__/);
  assert.deepEqual(generated.dagRun.logicalDate, date(1));
  assert.deepEqual(generated.dagRun.dataIntervalEnd, date(2));
  assert.deepEqual(generated.taskInstances[0].result, date(1));
  const explicit = await executor.runScheduled(dag, info, { runId: 'chosen' });
  assert.equal(explicit.dagRun.runId, 'chosen');

  const partitioned = new DAG({ dagId: 'partitioned', schedule: new CronPartitionTimetable('@daily'),
    tasks: [task('work', ({ partitionKey }) => partitionKey)] });
  const result = await executor.runScheduled(partitioned, {
    runAfter: date(2), logicalDate: null, dataInterval: null, partitionKey: '2026-01-01T00:00:00',
  });
  assert.equal(result.dagRun.logicalDate, null);
  assert.equal(result.dagRun.partitionKey, '2026-01-01T00:00:00');
  assert.deepEqual(result.dagRun.partitionDate, date(1));
  assert.equal(result.taskInstances[0].result, '2026-01-01T00:00:00');
});

test('asset materialization and trigger runs validate their timing', async () => {
  const dag = new DAG({ dagId: 'assets', schedule: '@daily', tasks: [task('work', () => 1)] });
  const executor = new LocalExecutor();
  const run = (options) => executor.run(dag, { runAfter: date(2), ...options });
  const noDate = await run({ runType: 'asset_materialization', runId: 'materialized', logicalDate: null });
  assert.equal(noDate.dagRun.logicalDate, null);
  assert.equal(noDate.dagRun.dataIntervalStart, null);
  const noInterval = await run({ runType: 'asset_materialization', runId: 'materialized_no_interval',
    logicalDate: date(1), dataInterval: null });
  assert.deepEqual(noInterval.dagRun.logicalDate, date(1));
  assert.equal(noInterval.dagRun.dataIntervalStart, null);
  const inferred = await run({ runType: 'asset_materialization', runId: 'materialized_inferred', logicalDate: date(1) });
  assert.deepEqual(inferred.dagRun.dataIntervalStart, date(1));
  const triggered = await run({ runType: 'asset_triggered', runId: 'triggered' });
  assert.equal(triggered.dagRun.logicalDate, null);
  const interval = { start: date(1), end: date(2) };
  await assert.rejects(run({ runType: 'asset_triggered', logicalDate: date(1) }), /do not have a logical date/);
  await assert.rejects(run({ runType: 'asset_materialization', logicalDate: null, dataInterval: interval }), /without a logical date/);
  await assert.rejects(run({ runType: 'asset_materialization', logicalDate: date(1),
    dataInterval: { start: date(2), end: date(1) } }), /at or after/);
  await assert.rejects(run({ logicalDate: null, dataInterval: interval }), /without a logical date/);
  await assert.rejects(run({ partitionKey: '2026-01-01' }), /partitioned DAG/);
});
