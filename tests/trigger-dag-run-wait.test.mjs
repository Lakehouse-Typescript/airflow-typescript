import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { setTimeout as delay } from 'node:timers/promises';
import test from 'node:test';
import { AirflowApiServer, createSqliteMetadataStore, DAG, SchedulerService, task, triggerDagRunOperator } from '../dist/index.js';
import { defaultTriggerRegistry } from '../dist/triggers.js';
import { dagRunStateOutcome, triggerDagRunTrigger, waitForDagRunPoll } from '../dist/trigger-dag-run-trigger.js';

test('DAG run triggers poll through intermediate states and stop on terminal outcomes', async () => {
  const identity = { dagId: 'child', runId: 'run' };
  const spec = triggerDagRunTrigger(identity, ['success'], ['failed'], 1);
  for (const [states, outcome] of [[['queued', 'running', 'success'], 'allowed'], [['failed'], 'failed'], [[null], 'missing']]) {
    let calls = 0;
    const trigger = defaultTriggerRegistry.create(spec, { getDagRunState: async () => states[calls++] });
    assert.deepEqual(await trigger.run(new AbortController().signal), {
      type: spec.type, ...identity, state: states.at(-1), outcome,
    });
    assert.equal(calls, states.length);
  }
  assert.equal(dagRunStateOutcome('running', ['success'], ['failed']), 'waiting');
  assert.throws(() => defaultTriggerRegistry.create(spec), /metadata context/);
  assert.throws(() => defaultTriggerRegistry.create({ ...spec, args: { ...spec.args, intervalMs: 0 } },
    { getDagRunState: async () => 'success' }), /polling interval/);
  const controller = new AbortController();
  controller.abort();
  await assert.rejects(waitForDagRunPoll(0, controller.signal));
  await assert.rejects(waitForDagRunPoll(100, controller.signal));
});

test('DAG trigger operators wait synchronously and resume after deferral', { timeout: 40_000 }, async () => {
  const store = createSqliteMetadataStore(':memory:');
  const suffix = randomUUID();
  const childId = 'child_' + suffix, parentId = 'parent_' + suffix;
  const child = new DAG({ dagId: childId, isPausedUponCreation: false, tasks: [task('work', () => 'done')] });
  const sync = triggerDagRunOperator('sync', { triggerDagId: childId, triggerRunId: 'sync',
    waitForCompletion: true, pokeIntervalMs: 10, deferrable: false });
  const deferred = triggerDagRunOperator('deferred', { triggerDagId: childId, triggerRunId: 'deferred',
    waitForCompletion: true, pokeIntervalMs: 10, deferrable: true }).dependsOn(sync);
  const reset = triggerDagRunOperator('reset', { triggerDagId: childId, triggerRunId: 'sync',
    resetDagRun: true }).dependsOn(deferred);
  const parent = new DAG({ dagId: parentId, isPausedUponCreation: false, tasks: [sync, deferred, reset] });
  const scheduler = new SchedulerService({ dags: [parent, child], metadataStore: store, maxConcurrency: 4 });
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
  try {
    await scheduler.runOnce();
    const response = await api.app.inject({ method: 'POST', url: `/api/v2/dags/${parentId}/dagRuns`,
      headers: { authorization: 'Bearer test' }, payload: { dag_run_id: 'parent', logical_date: null } });
    assert.equal(response.statusCode, 200, response.body);
    const deadline = Date.now() + 30_000;
    let run;
    do {
      await scheduler.runOnce();
      await scheduler.triggerer.runOnce();
      run = await store.getDagRun(parentId, 'parent');
      if (run?.state === 'success' || run?.state === 'failed') break;
      await delay(10);
    } while (Date.now() < deadline);
    const instances = await store.listTaskInstances(parentId, 'parent');
    assert.equal(run?.state, 'success', JSON.stringify(instances));
    assert.ok(instances.every((item) => item.state === 'success'));
    assert.equal(await store.getXCom(parentId, 'parent', 'deferred', 'trigger_run_id'), 'deferred');
    assert.ok(await store.getDagRun(childId, 'sync'));
  } finally {
    scheduler.executor.cancelDagRun(parentId, 'parent');
    await scheduler.stop();
    await api.close();
    await store.close();
  }
});
