import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { setTimeout as delay } from 'node:timers/promises';
import test from 'node:test';
import {
  createSqliteMetadataStore, DAG, dateTimeSensor, externalTaskSensor, LocalExecutor, SchedulerService,
  sensor, task, timeDeltaSensor, timeSensor, waitSensor,
} from '../dist/index.js';
import { externalTaskTriggerType } from '../dist/external-task-trigger.js';

async function until(check) {
  const deadline = Date.now() + 15_000;
  while (!(await check())) {
    if (Date.now() > deadline) throw new Error('Timed out waiting for the sensor.');
    await delay(10);
  }
}

test('temporal and external sensors validate resumed trigger events', { timeout: 45_000 }, async () => {
  const store = createSqliteMetadataStore(':memory:');
  const dag = new DAG({ dagId: 'sensor_events', timezone: 'UTC', tasks: [
    dateTimeSensor('time', { targetTime: new Date(Date.now() + 60_000), deferrable: true, timeoutMs: 60_000 }),
    externalTaskSensor('external', { externalDagId: 'upstream', externalTaskId: 'work',
      deferrable: true, timeoutMs: 60_000, pokeIntervalMs: 1 }),
  ] });
  const scheduler = new SchedulerService({ dags: [dag], metadataStore: store });
  try {
    for (const mode of ['valid', 'malformed', 'unknown']) {
      const runId = 'run_' + mode;
      const initial = await new LocalExecutor({ metadataStore: store }).run(dag, { runId });
      assert.ok(initial.taskInstances.every((instance) => instance.state === 'deferred'));
      const triggers = await store.db.selectFrom('task_triggers').selectAll()
        .where('dag_id', '=', dag.dagId).where('run_id', '=', runId).execute();
      assert.equal(triggers.length, 2);
      for (const trigger of triggers) {
        const owner = 'test_' + trigger.task_id;
        const now = new Date();
        assert.ok(await store.claimTaskTriggerForExecution(trigger.trigger_id, owner, now, new Date(+now + 60_000)));
        const event = trigger.task_id === 'time'
          ? mode === 'malformed' ? { wrong: true } : { triggeredAt: now.toISOString() }
          : mode === 'malformed' ? { type: 'wrong' }
            : { type: externalTaskTriggerType, status: mode === 'unknown' ? 'unknown' : 'success', runIds: ['upstream_run'] };
        assert.ok(await store.fireTaskTrigger(trigger.trigger_id, owner, event));
      }
      await scheduler.runOnce();
      await until(async () => ['success', 'failed'].includes((await store.getDagRun(dag.dagId, runId)).state));
      const instances = await store.listTaskInstances(dag.dagId, runId);
      assert.equal(instances.find((instance) => instance.taskId === 'time').state, mode === 'malformed' ? 'failed' : 'success');
      const external = instances.find((instance) => instance.taskId === 'external');
      assert.equal(external.state, mode === 'valid' ? 'success' : 'failed');
      if (mode !== 'valid') assert.match(external.error.message, /unexpected/);
    }
  } finally { await scheduler.stop(); await store.close(); }
});

test('sensor options validate date selectors and durations', async () => {
  for (const options of [{ executionDeltaMs: 1.5 }, { executionDateFn: 1 },
    { executionDeltaMs: 1, executionDateFn() {} }, { deferrable: 'yes' }]) {
    assert.throws(() => externalTaskSensor('invalid', options));
  }
  const dag = new DAG({ dagId: 'invalid_sensors', tasks: [
    externalTaskSensor('single_and_list', { externalDagId: 'source', externalTaskId: 'a', externalTaskIds: ['b'] }),
    externalTaskSensor('group_and_task', { externalDagId: 'source', externalTaskId: 'a', externalTaskGroupId: 'group' }),
    externalTaskSensor('bad_date', { externalDagId: 'source', executionDateFn: () => [new Date(NaN)] }),
    timeSensor('bad_time', { targetTime: '25:00', deferrable: false }),
    timeDeltaSensor('bad_delta', { delta: {}, deferrable: false }),
    waitSensor('negative_wait', { timeToWait: -1, deferrable: false }),
    waitSensor('short_wait', { timeToWait: '0.01s', deferrable: false }),
  ] });
  const result = await new LocalExecutor().run(dag);
  const states = Object.fromEntries(result.taskInstances.map((instance) => [instance.taskId, instance.state]));
  assert.deepEqual(states, { single_and_list: 'failed', group_and_task: 'failed', bad_date: 'failed',
    bad_time: 'failed', bad_delta: 'failed', negative_wait: 'failed', short_wait: 'success' });
});

test('nondeferrable wait sensors stop at the target or timeout', { timeout: 15_000 }, async () => {
  const result = await new LocalExecutor().run(new DAG({ dagId: 'wait_deadlines', tasks: [
    waitSensor('complete', { timeToWait: '1s', timeoutMs: 5000, deferrable: false }),
    waitSensor('timeout', { timeToWait: '10s', timeoutMs: 50, pokeIntervalMs: 1, deferrable: false }),
  ] }), { runId: 'run' });
  const complete = result.taskInstances.find((instance) => instance.taskId === 'complete');
  const timeout = result.taskInstances.find((instance) => instance.taskId === 'timeout');
  assert.equal(complete.state, 'success');
  assert.ok(complete.durationMs >= 900);
  assert.equal(timeout.state, 'failed');
  assert.equal(timeout.error.name, 'SensorTimeoutError');
});

for (const [name, options, expected] of [
  ['hard', {}, 'failed'],
  ['soft', { softFail: true }, 'skipped'],
  ['never', { neverFail: true }, 'skipped'],
]) {
  test(`a deferred sensor handles a trigger-reported timeout (${name})`, { timeout: 30_000 }, async () => {
    const store = createSqliteMetadataStore(':memory:');
    let pokes = 0, skips = 0;
    const dag = new DAG({ dagId: 'sensor_timeout_' + name, tasks: [sensor('wait', ({ defer }) => {
      pokes++;
      defer({ type: 'custom_timeout', args: {} });
    }, { ...options, onSkippedCallback: () => { skips++; } })] });
    const scheduler = new SchedulerService({ dags: [dag], metadataStore: store });
    try {
      const initial = await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
      assert.equal(initial.taskInstances[0].state, 'deferred');
      const [trigger] = await store.listTaskTriggersForExecution();
      const owner = randomUUID();
      const now = new Date();
      assert.ok(await store.claimTaskTriggerForExecution(trigger.triggerId, owner, now, new Date(+now + 60_000)));
      assert.ok(await store.failTaskTrigger(trigger.triggerId, owner, {
        name: 'SensorTimeoutError', message: 'The sensor timed out.', stack: null,
      }));
      await scheduler.runOnce();
      await until(async () => (await store.getTaskInstance(dag.dagId, 'run', 'wait'))?.state === expected);
      const instance = await store.getTaskInstance(dag.dagId, 'run', 'wait');
      assert.equal(pokes, 1);
      assert.equal(skips, expected === 'skipped' ? 1 : 0);
      if (expected === 'failed') assert.equal(instance.error.name, 'SensorTimeoutError');
    } finally { await scheduler.stop(); await store.close(); }
  });
}

test('nondeferrable temporal sensors wait until their timeout', { timeout: 10_000 }, async () => {
  const dag = new DAG({ dagId: 'future_sensor', timezone: 'UTC', tasks: [
    dateTimeSensor('future', { targetTime: new Date(Date.now() + 3_600_000), deferrable: false,
      timeoutMs: 60, pokeIntervalMs: 10, softFail: true }),
  ] });
  const result = await new LocalExecutor().run(dag);
  assert.equal(result.taskInstances[0].state, 'skipped');
  assert.ok(result.events.filter((event) => event.type === 'task_instance_state' && event.state === 'running').length > 0);
});

test('nondeferrable external task sensors poll a running task until it completes', { timeout: 15_000 }, async () => {
  const store = createSqliteMetadataStore(':memory:');
  const executor = new LocalExecutor({ metadataStore: store });
  const date = new Date('2026-01-01T00:00:00Z');
  let start, release, observed, sourceRun, targetRun;
  const started = new Promise((resolve) => { start = resolve; });
  const hold = new Promise((resolve) => { release = resolve; });
  const readStarted = new Promise((resolve) => { observed = resolve; });
  const read = store.getExternalTaskStates.bind(store);
  store.getExternalTaskStates = async (...args) => { const result = await read(...args); observed(); return result; };
  try {
    const source = new DAG({ dagId: 'source_wait', tasks: [task('work', async () => { start(); await hold; return 'done'; })] });
    const target = new DAG({ dagId: 'target_wait', tasks: [externalTaskSensor('wait', {
      externalDagId: 'source_wait', externalTaskId: 'work', deferrable: false, pokeIntervalMs: 10, timeoutMs: 5000,
    })] });
    sourceRun = executor.run(source, { runId: 'source', logicalDate: date });
    await started;
    targetRun = executor.run(target, { runId: 'target', logicalDate: date });
    await Promise.race([readStarted, targetRun.then(() => { throw new Error('Sensor finished before observing the source.'); })]);
    release();
    assert.equal((await sourceRun).dagRun.state, 'success');
    const result = await targetRun;
    assert.equal(result.dagRun.state, 'success', JSON.stringify(result.taskInstances));
    assert.deepEqual(await store.getXCom('target_wait', 'target', 'wait', 'external_run_ids'), ['source']);
  } finally {
    release();
    await sourceRun?.catch(() => {});
    await targetRun?.catch(() => {});
    await store.close();
  }
});
