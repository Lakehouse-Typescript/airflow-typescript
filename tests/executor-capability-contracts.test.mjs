import assert from 'node:assert/strict';
import test from 'node:test';
import {
  AsyncCallback, DAG, DeadlineAlert, DeadlineReference, LocalExecutor, SyncCallback, task,
} from '../dist/index.js';
import { deserializeDAGDefinition } from '../dist/dag-serialization.js';

test('serialized execution reports every unsupported pinned capability', async () => {
  const reference = DeadlineReference.DAGRUN_QUEUED_AT;
  const definition = new DAG({
    dagId: 'capabilities',
    tasks: [task('work', () => 1, { onSuccessCallback: () => {},
      retryPolicy: { evaluate: () => ({ action: 'fail' }) }, mapIndexTemplate: '{{ custom() }}' }),
    task('other', () => 2, { executor: 'missing' })],
    onFailureCallback: () => {},
    userDefinedMacros: { custom: () => 'name' },
    deadline: [
      new DeadlineAlert({ name: 'sync', reference, intervalMs: 0, callback: new SyncCallback(() => {}) }),
      new DeadlineAlert({ name: 'async', reference, intervalMs: 0, callback: new AsyncCallback(() => {}) }),
      new DeadlineAlert({ name: 'other_sync', reference, intervalMs: 0,
        callback: new SyncCallback(() => {}, { executor: 'missing' }) }),
    ],
  }).toDefinition();
  const dag = deserializeDAGDefinition(JSON.parse(JSON.stringify(definition)));
  const runner = { async run() {} };
  const executor = new LocalExecutor({ taskRunner: runner });
  assert.deepEqual(executor.getSerializedDagRuntimeLimitations(dag), [
    'executor "LocalExecutor" does not execute pinned bundle code',
    'executor "LocalExecutor" does not support pinned task callbacks',
    'executor "LocalExecutor" does not support pinned DAG callbacks',
    'executor "LocalExecutor" does not support pinned retry policies',
    'executor "LocalExecutor" does not support pinned template extension rendering',
    'executor "missing" is not configured',
    'executor "LocalExecutor" does not support pinned deadline callbacks',
    'executor "LocalExecutor" does not support pinned async deadline callbacks',
    'deadline callback executor "missing" is not configured',
  ]);
  await assert.rejects(executor.run(dag), /cannot evaluate task "work" retry policy/);

  const full = { ...runner, runsPinnedBundleCode: true, async runTaskCallbacks() {},
    async runDagCallbacks() {}, async runRetryPolicy() {}, async renderMapIndex() {},
    async runDeadlineCallback() {}, async runAsyncDeadlineCallback() {} };
  const capable = new LocalExecutor({ taskRunner: full, taskRunners: { missing: full } });
  assert.deepEqual(capable.getSerializedDagRuntimeLimitations(dag), []);
  await assert.rejects(executor.runDeadlineCallback(dag, 'unknown', {}), /not found/);
  await assert.rejects(executor.runAsyncDeadlineCallback(dag, 'sync', {}), /not found/);
  await assert.rejects(executor.runDeadlineCallback(dag, 'sync', {}), /does not support synchronous/);
  await assert.rejects(executor.runAsyncDeadlineCallback(dag, 'async', {}), /does not support asynchronous/);
  await assert.rejects(executor.runDeadlineCallback(dag, 'other_sync', {}), /unconfigured executor/);
});

test('serialized map index rendering and missing executors fail before task execution', async () => {
  const executor = new LocalExecutor({ taskRunner: { async run() { assert.fail('unexpected execution'); } } });
  const make = (options, extensions = {}) => deserializeDAGDefinition(new DAG({ dagId: 'limited',
    tasks: [task('work', () => 1, options)], ...extensions }).toDefinition());
  const missing = make({ executor: 'missing' });
  await assert.rejects(executor.run(missing), /unconfigured executor "missing"/);
  const template = make({ mapIndexTemplate: '{{ custom() }}' }, { userDefinedFilters: { custom: () => '' } });
  await assert.rejects(executor.run(template), /cannot render task "work" map index/);
});
