import assert from 'node:assert/strict';
import { setTimeout as delay } from 'node:timers/promises';
import test from 'node:test';
import { createSqliteMetadataStore, DAG, LocalExecutor, SchedulerService, task, triggerDagRunOperator } from '../dist/index.js';
import { triggerDagRunTriggerType } from '../dist/trigger-dag-run-trigger.js';

test('DAG trigger validates rendered options before requesting a run', async () => {
  for (const [options, message] of [
    [{ waitForCompletion: 'yes' }, /booleans/],
    [{ skipWhenAlreadyExists: 'yes' }, /booleans/],
    [{ triggerRunId: 42 }, /triggerRunId/],
    [{ conf: '{' }, /JSON object/],
    [{ conf: '[]' }, /JSON object/],
    [{ conf: 42 }, /JSON object/],
  ]) {
    const operator = triggerDagRunOperator('trigger', { triggerDagId: 'child', triggerRunId: 'run', ...options });
    const result = await new LocalExecutor().run(new DAG({ dagId: 'invalid_trigger', tasks: [operator] }));
    assert.equal(result.taskInstances[0].state, 'failed');
    assert.match(result.taskInstances[0].error.message, message);
  }
});

test('resumed DAG triggers validate the event and configured states', { timeout: 60_000 }, async () => {
  const store = createSqliteMetadataStore(':memory:');
  const child = new DAG({ dagId: 'child', isPausedUponCreation: false, tasks: [task('work', () => 1)] });
  await store.saveDagDefinition(child.toDefinition());
  const cases = [
    ['invalid', () => null, /unexpected event/],
    ['different', (event) => ({ ...event, runId: 'other' }), /different run/],
    ['waiting', (event) => ({ ...event, state: 'running' }), /before the run/],
    ['failed', (event) => ({ ...event, state: 'failed' }), /failed state/],
    ['missing', (event) => ({ ...event, state: null }), /not found/],
    ['success', (event) => event, null],
  ];
  try {
    for (const [name, makeEvent, error] of cases) {
      const runId = 'child_' + name;
      const parent = new DAG({ dagId: 'parent_' + name, isPausedUponCreation: false, tasks: [
        triggerDagRunOperator('trigger', { triggerDagId: 'child', triggerRunId: runId,
          waitForCompletion: true, deferrable: true, pokeIntervalMs: 1 }),
      ] });
      const initial = await new LocalExecutor({ metadataStore: store }).run(parent, { runId: 'parent' });
      assert.equal(initial.taskInstances[0].state, 'deferred');
      const [trigger] = await store.listTaskTriggersForExecution();
      const now = new Date();
      assert.ok(await store.claimTaskTriggerForExecution(trigger.triggerId, 'test', now, new Date(+now + 60_000)));
      assert.ok(await store.fireTaskTrigger(trigger.triggerId, 'test', makeEvent({
        type: triggerDagRunTriggerType, dagId: 'child', runId, state: 'success',
      })));
      const scheduler = new SchedulerService({ dags: [parent, child], metadataStore: store });
      try {
        const deadline = Date.now() + 15_000;
        let run;
        do {
          await scheduler.runOnce();
          run = await store.getDagRun(parent.dagId, 'parent');
          if (run.state === 'success' || run.state === 'failed') break;
          await delay(10);
        } while (Date.now() < deadline);
        const instance = await store.getTaskInstance(parent.dagId, 'parent', 'trigger');
        assert.equal(run.state, error ? 'failed' : 'success', JSON.stringify(instance));
        if (error) assert.match(instance.error.message, error);
      } finally { await scheduler.stop(); }
    }
  } finally { await store.close(); }
});

test('DAG trigger requests report invalid intervals and disappearing runs', async () => {
  const { registerTimetable } = await import('../dist/index.js');
  const { triggerDagRun } = await import('../dist/trigger-dag-run-service.js');
  const { TriggerDagRunError } = await import('../dist/trigger-dag-run-types.js');
  const store = createSqliteMetadataStore(':memory:');
  const timetable = {
    timetableType: 'test.reversed_interval', description: 'Reversed interval', periodic: true,
    serialize: () => ({}), nextRunInfo: () => null,
    inferManualDataInterval: () => ({ start: new Date('2026-01-02Z'), end: new Date('2026-01-01Z') }),
  };
  registerTimetable(timetable.timetableType, () => timetable);
  const request = { dagId: 'target', runId: 'run', logicalDate: '2026-01-01T00:00:00Z',
    runAfter: '2026-01-01T00:00:00Z', conf: {}, resetDagRun: false, failWhenDagIsPaused: false };
  const parent = { dagId: 'parent', runId: 'run', executionLease: 'lease' };
  const createRun = store.tryCreateDagRun;
  try {
    const dag = new DAG({ dagId: 'target', isPausedUponCreation: false, schedule: timetable,
      tasks: [task('work', () => 1)] });
    await store.saveDagDefinition(dag.toDefinition());
    await assert.rejects(triggerDagRun(store, { ...request, conf: { nested: { __classname__: 'value' } } }, parent),
      /reserved serialization keys/);
    await assert.rejects(triggerDagRun(store, request, parent), /data interval must end/);
    store.tryCreateDagRun = async () => false;
    await assert.rejects(triggerDagRun(store, { ...request, logicalDate: null }, parent),
      (error) => error instanceof TriggerDagRunError && error.statusCode === 409);
  } finally {
    store.tryCreateDagRun = createRun;
    await store.close();
  }
});
