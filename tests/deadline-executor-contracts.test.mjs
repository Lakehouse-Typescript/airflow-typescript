import assert from 'node:assert/strict';
import test from 'node:test';
import { AsyncCallback, DAG, DeadlineAlert, DeadlineReference, InlineTaskRunner, LocalExecutor, SyncCallback, task } from '../dist/index.js';

test('deadline alerts require a callback wrapper', () => {
  assert.throws(() => new DeadlineAlert({ reference: DeadlineReference.DAGRUN_QUEUED_AT,
    intervalMs: 0, callback: () => {} }), /SyncCallback or AsyncCallback/);
});

function makeDag() {
  const reference = DeadlineReference.DAGRUN_QUEUED_AT;
  return new DAG({ dagId: 'deadline_contract', tasks: [task('work', () => 1)], deadline: [
    new DeadlineAlert({ name: 'async', reference, intervalMs: 0, callback: new AsyncCallback(() => {}) }),
    new DeadlineAlert({ name: 'sync', reference, intervalMs: 0,
      callback: new SyncCallback(() => {}, { executor: 'missing' }) }),
  ] });
}

const context = { dag_run: { dagId: 'deadline_contract', runId: 'run' },
  deadline: { name: 'async', deadline_time: new Date(0) } };
const run = async () => { throw new Error('Unexpected task execution'); };

test('inline deadline dispatch validates callback type and waits for completion', async () => {
  const dag = makeDag();
  const runner = new InlineTaskRunner();
  await assert.rejects(runner.runDeadlineCallback(dag, 'missing', context), /not found/);
  await assert.rejects(runner.runDeadlineCallback(dag, 'async', context), /not found/);
  let completed = false;
  const reference = DeadlineReference.DAGRUN_QUEUED_AT;
  const syncDag = new DAG({ dagId: 'inline_deadline', tasks: [task('work', () => 1)], deadline: [
    new DeadlineAlert({ name: 'sync', reference, intervalMs: 0,
      callback: new SyncCallback(async ({ context: received }) => {
        await Promise.resolve();
        assert.equal(received, context);
        completed = true;
      }) }),
  ] });
  await runner.runDeadlineCallback(syncDag, 'sync', context);
  assert.equal(completed, true);
});

test('fixed deadlines must remain within the supported date range', () => {
  const reference = DeadlineReference.FIXED_DATETIME(new Date(8_640_000_000_000_000));
  assert.throws(() => new DeadlineAlert({
    reference, intervalMs: 1, callback: new SyncCallback(() => {}),
  }), /supported date/);
  const earliest = DeadlineReference.FIXED_DATETIME(new Date(-8_640_000_000_000_000));
  assert.throws(() => new DeadlineAlert({
    reference: earliest, intervalMs: -1, callback: new SyncCallback(() => {}),
  }), /supported date/);
});

test('deadline dispatch rejects missing callbacks and unsupported executors', async () => {
  const dag = makeDag();
  const executor = new LocalExecutor({ taskRunner: { run } });
  await assert.rejects(executor.runAsyncDeadlineCallback(dag, 'missing', context), /not found/);
  await assert.rejects(executor.runAsyncDeadlineCallback(dag, 'sync', context), /not found/);
  await assert.rejects(executor.runAsyncDeadlineCallback(dag, 'async', context), /does not support/);
  await assert.rejects(executor.runDeadlineCallback(dag, 'async', context), /not found/);
  await assert.rejects(executor.runDeadlineCallback(dag, 'sync', context), /unconfigured executor/);
});

test('deadline dispatch respects cancellation for remote and cooperative runners', async () => {
  const dag = makeDag();
  const seen = [];
  const executor = new LocalExecutor({ taskRunner: { run, runAsyncDeadlineCallback: async (...args) => {
    seen.push(args);
  } } });
  await executor.runAsyncDeadlineCallback(dag, 'async', context);
  assert.equal(seen[0][0], dag);
  assert.equal(seen[0][1], 'async');
  assert.equal(seen[0][2], context);

  const aborted = new AbortController();
  aborted.abort(new Error('already stopped'));
  await assert.rejects(executor.runAsyncDeadlineCallback(dag, 'async', context, aborted.signal), /already stopped/);
  assert.equal(seen.length, 1);

  for (const waitsForCancellation of [false, true]) {
    const controller = new AbortController();
    const runner = { run, waitsForCancellation, runAsyncDeadlineCallback: async (_, name, ctx, signal) => {
      assert.equal(name, 'async');
      assert.equal(ctx, context);
      await new Promise((resolve, reject) => {
        signal.addEventListener('abort', () => reject(signal.reason), { once: true });
        setImmediate(() => controller.abort(new Error('stopped')));
      });
    } };
    await assert.rejects(new LocalExecutor({ taskRunner: runner })
      .runAsyncDeadlineCallback(dag, 'async', context, controller.signal), /stopped/);
  }
});
