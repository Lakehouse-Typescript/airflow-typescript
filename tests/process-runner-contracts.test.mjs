import assert from 'node:assert/strict';
import test from 'node:test';
import { createSqliteMetadataStore, DAG, ProcessTaskRunner, task, TriggererService } from '../dist/index.js';

test('process execution requires a pinned DAG source for every operation', async () => {
  for (const value of [-1, 0.5, NaN, Infinity]) {
    assert.throws(() => new ProcessTaskRunner({ killedTaskCleanupTimeMs: value }), /non-negative safe integer/);
  }
  const runner = new ProcessTaskRunner({ killedTaskCleanupTimeMs: 0 });
  const work = task('work', () => 1);
  const dag = new DAG({ dagId: 'unpublished', tasks: [work] });
  const context = {};
  await assert.rejects(runner.run(work, context, {}), /Task "work".*DagDirectorySource/);
  await assert.rejects(runner.runTaskCallbacks(work, 'success', context), /Task "work".*callbacks/);
  await assert.rejects(runner.runDagCallbacks(dag, work, 'failure', context), /DAG "unpublished".*callbacks/);
  await assert.rejects(runner.runRetryPolicy(work, new Error('failed'), 1, 2, context), /retry policies/);
  await assert.rejects(runner.renderMapIndex(work, context, {}), /map indexes/);
  await assert.rejects(runner.runDeadlineCallback(dag, 'deadline', context), /deadline callbacks/);
  await assert.rejects(runner.runAsyncDeadlineCallback(dag, 'deadline', context), /deadline callbacks/);
});

test('triggerer validates configuration and handles its lifecycle', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const options = { metadataStore: store, pollTriggers: false, pollAsyncDeadlineCallbacks: false };
  let triggerer;
  try {
    for (const [setting, error] of [
      [{ pollAsyncDeadlineCallbacks: 'no' }, /pollAsyncDeadlineCallbacks/],
      [{ allTeams: 'no' }, /allTeams/], [{ maxConcurrency: 0 }, /maxConcurrency/],
      [{ maxConcurrency: 1.5 }, /maxConcurrency/], [{ pollIntervalMs: 9 }, /pollIntervalMs/],
      [{ pollIntervalMs: 60001 }, /pollIntervalMs/], [{ leaseDurationMs: 999 }, /leaseDurationMs/],
      [{ pollTriggers: 'no' }, /pollTriggers/],
    ]) assert.throws(() => new TriggererService({ ...options, ...setting }), error);
    triggerer = new TriggererService({ ...options, maxConcurrency: 2, pollIntervalMs: 10, leaseDurationMs: 1000 });
    assert.equal(triggerer.availableCapacity, 2);
    assert.equal(triggerer.isRunning, false);
    await assert.rejects(triggerer.runOnce(new Date(NaN)), /time must be a valid Date/);
    await assert.rejects(triggerer.dispatchDeadlineCallback({ deadline: {}, context: {} }, new Date(NaN)),
      /start time must be a valid Date/);
    triggerer.start();
    assert.equal(triggerer.isRunning, true);
    assert.throws(() => triggerer.start(), /already running/);
    await triggerer.stop();
    assert.equal(triggerer.isRunning, false);
    assert.equal(await triggerer.dispatchDeadlineCallback({ deadline: {} }), false);
    await triggerer.runOnce();
    triggerer.start();
    await triggerer.stop();
  } finally { await triggerer?.stop(); await store.close(); }
});
