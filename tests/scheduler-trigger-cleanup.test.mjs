import assert from 'node:assert/strict';
import { setTimeout as delay } from 'node:timers/promises';
import test from 'node:test';
import { createSqliteMetadataStore, DAG, LocalExecutor, SchedulerService, sensor, timeTrigger } from '../dist/index.js';

async function until(check) {
  const deadline = Date.now() + 15_000;
  while (Date.now() < deadline) {
    if (await check()) return;
    await delay(10);
  }
  throw new Error('The resumed run did not reach the expected state.');
}

for (const interrupted of [false, true]) {
  test(`scheduler reports trigger cleanup failures (interrupted: ${interrupted})`, {
    timeout: 30_000,
  }, async () => {
    const store = createSqliteMetadataStore(':memory:');
    const errors = [];
    let resumed = false;
    const dag = new DAG({ dagId: 'trigger_cleanup', isPausedUponCreation: false, tasks: [
      sensor('wait', ({ triggerEvent, defer }) => {
        if (triggerEvent === undefined) defer(timeTrigger(new Date(0)));
        resumed = true;
        return interrupted ? new Promise(() => {}) : true;
      }),
    ] });
    const scheduler = new SchedulerService({ dags: [dag], metadataStore: store, shutdownGracePeriodMs: 0,
      onError: (error, dagId, runId) => errors.push([error.message, dagId, runId]) });
    const method = interrupted ? 'releaseTaskTriggerClaims' : 'acknowledgeTaskTriggerClaims';
    const cleanup = store[method];
    try {
      const first = await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
      assert.equal(first.taskInstances[0].state, 'deferred');
      const [trigger] = await store.listTaskTriggersForExecution();
      const now = new Date();
      assert.ok(await store.claimTaskTriggerForExecution(trigger.triggerId, 'test', now, new Date(+now + 60_000)));
      assert.ok(await store.fireTaskTrigger(trigger.triggerId, 'test', { ready: true }));
      store[method] = async () => { throw new Error('Trigger cleanup unavailable'); };
      await scheduler.runOnce();
      await until(() => resumed);
      if (interrupted) await scheduler.stop();
      else await until(() => errors.length > 0);
      assert.deepEqual(errors, [['Trigger cleanup unavailable', dag.dagId, 'run']]);
      assert.equal((await store.getTaskInstance(dag.dagId, 'run', 'wait')).state,
        interrupted ? 'running' : 'success');
    } finally {
      store[method] = cleanup;
      await scheduler.stop();
      await store.close();
    }
  });
}
