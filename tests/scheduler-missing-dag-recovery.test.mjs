import assert from 'node:assert/strict';
import { setTimeout as delay } from 'node:timers/promises';
import test from 'node:test';
import { createSqliteMetadataStore, DAG, LocalExecutor, SchedulerService, sensor, task, timeTrigger } from '../dist/index.js';
import { createManualDagRun } from '../dist/manual-dag-run-service.js';

test('stale scheduler selections report missing DAGs once and resume after registration', { timeout: 30_000 }, async () => {
  const store = createSqliteMetadataStore(':memory:');
  const queued = new DAG({ dagId: 'queued', isPausedUponCreation: false, tasks: [task('work', () => 'done')] });
  const deferred = new DAG({ dagId: 'deferred', isPausedUponCreation: false, tasks: [
    sensor('work', (context) => {
      if (context.triggerEvent === undefined) return context.defer(timeTrigger(new Date(0)));
      return true;
    }),
  ] });
  const known = new DAG({ dagId: 'known', tasks: [task('work', () => 1)] });
  const errors = [];
  const scheduler = new SchedulerService({ dags: [known], metadataStore: store,
    onError: (error, dagId, runId) => errors.push([dagId, runId, error.message]) });
  const listQueued = store.listReadyDagRunRecords;
  const listDeferred = store.listReadyDeferredDagRuns;
  let recovery;
  try {
    await store.saveDagDefinition(queued.toDefinition());
    await createManualDagRun(store, { dagId: queued.dagId, runId: 'run', logicalDate: null, triggeredBy: 'cli' });
    await new LocalExecutor({ metadataStore: store }).run(deferred, { runId: 'run' });
    const [trigger] = await store.listTaskTriggersForExecution();
    const now = new Date();
    assert.ok(await store.claimTaskTriggerForExecution(trigger.triggerId, 'test', now, new Date(+now + 60_000)));
    assert.ok(await store.fireTaskTrigger(trigger.triggerId, 'test', { triggeredAt: now.toISOString() }));

    // Simulate selections made just before the scheduler's registered DAGs changed.
    store.listReadyDagRunRecords = (now, page) => listQueued.call(store, now, page, undefined);
    store.listReadyDeferredDagRuns = (now, limit, scope, offset) =>
      listDeferred.call(store, now, limit, undefined, offset);
    await scheduler.runOnce();
    await scheduler.runOnce();
    assert.deepEqual(errors.map(([id]) => id).sort(), ['deferred', 'queued']);
    assert.match(errors.find(([id]) => id === 'queued')[2], /No loaded DAG.*queued/);
    assert.match(errors.find(([id]) => id === 'deferred')[2], /No loaded DAG.*deferred/);
    assert.equal((await store.getDagRun('queued', 'run')).state, 'queued');
    assert.equal((await store.getDagRun('deferred', 'run')).state, 'running');

    store.listReadyDagRunRecords = listQueued;
    store.listReadyDeferredDagRuns = listDeferred;
    recovery = new SchedulerService({ dags: [queued, deferred], metadataStore: store });
    const deadline = Date.now() + 15_000;
    while (Date.now() < deadline) {
      await recovery.runOnce();
      const states = await Promise.all(['queued', 'deferred'].map((id) => store.getDagRun(id, 'run')));
      if (states.every((run) => run.state === 'success')) return;
      await delay(10);
    }
    assert.fail('Registered DAGs did not resume');
  } finally {
    store.listReadyDagRunRecords = listQueued;
    store.listReadyDeferredDagRuns = listDeferred;
    await scheduler.stop();
    if (recovery) await recovery.stop();
    await store.close();
  }
});
