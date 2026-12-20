import assert from 'node:assert/strict';
import test from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import { createSqliteMetadataStore, DAG, LocalExecutor, SchedulerService, sensor, timeTrigger } from '../dist/index.js';

test('a resumed sensor honors its execution deadline while its callback runs', { timeout: 30_000 }, async () => {
  const store = createSqliteMetadataStore(':memory:');
  let calls = 0, resumedCallback = false;
  const dag = new DAG({ dagId: 'callback_deadline', isPausedUponCreation: false, tasks: [
    sensor('wait', (context) => {
      calls++;
      if (context.triggerEvent === undefined) context.defer(timeTrigger(new Date(0)));
      return true;
    }, { executionTimeoutMs: 1000, timeoutMs: 60_000, onExecuteCallback: async (context) => {
      if (context.triggerEvent !== undefined) {
        resumedCallback = true;
        await delay(1200);
      }
    } }),
  ] });
  const scheduler = new SchedulerService({ dags: [dag], metadataStore: store });
  try {
    const first = await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    assert.equal(first.taskInstances[0].state, 'deferred');
    const [trigger] = await store.listTaskTriggersForExecution();
    const now = new Date();
    assert.ok(await store.claimTaskTriggerForExecution(trigger.triggerId, 'test', now, new Date(+now + 60_000)));
    assert.ok(await store.fireTaskTrigger(trigger.triggerId, 'test', { triggeredAt: now.toISOString() }));
    await scheduler.runOnce();
    const deadline = Date.now() + 15_000;
    let instance;
    while (Date.now() < deadline) {
      instance = await store.getTaskInstance(dag.dagId, 'run', 'wait');
      if (instance?.state === 'failed') break;
      await delay(10);
    }
    assert.equal(resumedCallback, true);
    assert.equal(instance?.state, 'failed');
    assert.equal(instance.error.name, 'TaskExecutionTimeoutError');
    assert.equal(calls, 1);
  } finally {
    await scheduler.stop();
    await store.close();
  }
});
