import assert from 'node:assert/strict';
import test from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import { createSqliteMetadataStore, DAG, SchedulerService, sensor, timeTrigger } from '../dist/index.js';
import { createManualDagRun } from '../dist/manual-dag-run-service.js';

test('deferred runs retry a missing pinned bundle and report the error once', { timeout: 30_000 }, async () => {
  const store = createSqliteMetadataStore(':memory:');
  const executions = [];
  const versions = ['a', 'b'].map((value) => {
    const dag = new DAG({ dagId: 'deferred_bundle', isPausedUponCreation: false,
      tasks: [sensor('wait', ({ triggerEvent, defer }) => {
        if (triggerEvent === undefined) defer(timeTrigger(new Date(0)));
        executions.push(value);
        return true;
      })] });
    const bundle = { bundleName: 'bundle', bundleVersion: value.repeat(64), archive: 'archive_' + value };
    return { sourceRoot: '/virtual/bundle', filePaths: ['/virtual/bundle/dag.ts'], bundle,
      dags: [{ dag, sourceFile: '/virtual/bundle/dag.ts', parsedAt: new Date() }] };
  });
  let current = 0;
  let available = false;
  const errors = [];
  const readBundle = store.getDagBundleSnapshot;
  store.getDagBundleSnapshot = async function (...args) {
    return available ? readBundle.apply(this, args) : null;
  };
  const scheduler = new SchedulerService({
    metadataStore: store,
    onError: (error, dagId, runId) => errors.push([error.message, dagId, runId]),
    dagSource: {
      bundleName: 'bundle',
      async load() { return versions[current]; },
      async loadVersion(bundle) { return versions.find((entry) => entry.bundle.bundleVersion === bundle.bundleVersion); },
    },
  });
  const waitFor = async (state) => {
    const deadline = Date.now() + 10_000;
    while (Date.now() < deadline) {
      if ((await store.getTaskInstance('deferred_bundle', 'run', 'wait'))?.state === state) return;
      if (state === 'success') await scheduler.runOnce();
      await delay(10);
    }
    assert.fail('Task did not reach ' + state + ': ' + JSON.stringify(errors));
  };
  try {
    await scheduler.runOnce();
    await createManualDagRun(store, { dagId: 'deferred_bundle', runId: 'run', logicalDate: null, triggeredBy: 'cli' });
    await scheduler.runOnce();
    await waitFor('deferred');
    const [trigger] = await store.listTaskTriggersForExecution();
    const now = new Date();
    assert.ok(await store.claimTaskTriggerForExecution(trigger.triggerId, 'test', now, new Date(+now + 60_000)));
    assert.ok(await store.fireTaskTrigger(trigger.triggerId, 'test', { triggeredAt: now.toISOString() }));
    current = 1;
    await scheduler.runOnce();
    await scheduler.runOnce();
    assert.equal(errors.length, 1);
    assert.match(errors[0][0], /snapshot.*was not found/);
    assert.deepEqual(errors[0].slice(1), ['deferred_bundle', 'run']);
    await waitFor('deferred');
    available = true;
    await scheduler.runOnce();
    await waitFor('success');
    assert.deepEqual(executions, ['a']);
  } finally {
    store.getDagBundleSnapshot = readBundle;
    await scheduler.stop();
    await store.close();
  }
});
