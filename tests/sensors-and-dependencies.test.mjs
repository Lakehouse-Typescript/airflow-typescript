import assert from 'node:assert/strict';
import test from 'node:test';
import {
  chain, chainLinear, crossDownstream, createSqliteMetadataStore, DAG, dateTimeSensor, externalTaskSensor,
  LocalExecutor, parseYamlDags, skipTask, task, taskGroup, timeDeltaSensor, timeSensor, triggerDagRunOperator, waitSensor,
} from '../dist/index.js';

test('dependency helpers connect layers, outputs and task groups', async () => {
  const a = task('a', () => 1);
  const b = task('b', () => 2);
  const c = task('c', () => 3);
  const d = task('d', () => 4);
  const group = taskGroup('group', () => task('inner', () => 5));
  chain([a.output, b], [c, d]);
  assert.deepEqual(c.upstreamTasks.map((item) => item.taskId), ['a']);
  assert.deepEqual(d.upstreamTasks.map((item) => item.taskId), ['b']);
  crossDownstream([c, d], group);
  assert.deepEqual(group.rootTasks[0].upstreamTasks.map((item) => item.taskId), ['c', 'd']);
  chainLinear(a, [b, c], d);
  assert.ok(!d.upstreamTasks.includes(a));
  assert.throws(() => chain([a], [b, c]), /different lengths/);
  assert.throws(() => chainLinear(), /at least one/);
  assert.throws(() => chainLinear([]), /at least two/);
  assert.throws(() => crossDownstream(null, a), /array/);
  assert.throws(() => chain(a, {}), /dependencies/);
  assert.throws(() => crossDownstream(group.tasks, group), /own tasks/);
  const store = createSqliteMetadataStore(':memory:');
  try {
    const result = await new LocalExecutor({ metadataStore: store }).run(
      new DAG({ dagId: 'dependencies', tasks: [a, b, c, d, group] }), { runId: 'run' });
    assert.equal(result.dagRun.state, 'success');
  } finally { await store.close(); }
});

test('temporal sensors resolve elapsed dates and validate inputs', async () => {
  const store = createSqliteMetadataStore(':memory:');
  try {
    const dag = new DAG({ dagId: 'temporal', timezone: 'UTC', tasks: [
      dateTimeSensor('date', { targetTime: new Date('2000-01-01T00:00:00Z'), deferrable: false }),
      timeSensor('time', { targetTime: '00:00', deferrable: false }),
      timeDeltaSensor('delta', { delta: '-1', deferrable: false }),
      waitSensor('wait', { timeToWait: 0, deferrable: false }),
    ] });
    const result = await new LocalExecutor({ metadataStore: store }).run(dag, {
      runId: 'run', logicalDate: new Date('2020-01-01T00:00:00Z'),
    });
    assert.ok(result.taskInstances.every((instance) => instance.state === 'success'), JSON.stringify(result.taskInstances));
    assert.throws(() => dateTimeSensor('bad', { targetTime: new Date('invalid') }), /targetTime/);
    assert.throws(() => waitSensor('bad', { deferrable: 'yes' }), /deferrable/);
  } finally { await store.close(); }
});

test('external task sensors observe success, failure and skip states', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const executor = new LocalExecutor({ metadataStore: store });
  const date = new Date('2026-01-01T00:00:00Z');
  try {
    const source = new DAG({ dagId: 'external', tasks: [
      task('ok', () => 'done'),
      task('failed', () => { throw new Error('failed'); }),
      task('skipped', () => skipTask('skip')),
    ] });
    await executor.run(source, { runId: 'source', logicalDate: date, runAfter: date });
    const sensor = (id, externalTaskId, extra = {}) => externalTaskSensor(id, {
      externalDagId: 'external', externalTaskId, deferrable: false, ...extra,
    });
    const target = new DAG({ dagId: 'sensors', tasks: [
      sensor('success', 'ok'),
      sensor('failure', 'failed', { failedStates: ['failed'] }),
      sensor('soft_failure', 'failed', { failedStates: ['failed'], softFail: true }),
      sensor('skip', 'skipped', { skippedStates: ['skipped'] }),
      externalTaskSensor('missing', { externalDagId: 'absent', checkExistence: true, deferrable: false }),
    ] });
    const result = await executor.run(target, { runId: 'target', logicalDate: date, runAfter: date });
    const states = Object.fromEntries(result.taskInstances.map((instance) => [instance.taskId, instance.state]));
    assert.deepEqual(states, { success: 'success', failure: 'failed', soft_failure: 'skipped', skip: 'skipped', missing: 'failed' });
    assert.throws(() => externalTaskSensor('bad', { executionDeltaMs: 1, executionDateFn: () => date }), /mutually exclusive/);
  } finally { await store.close(); }
});

test('DAG trigger operators create runs and handle existing runs', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const executor = new LocalExecutor({ metadataStore: store });
  const date = '2026-01-01T00:00:00Z';
  try {
    const target = new DAG({ dagId: 'trigger_target', isPausedUponCreation: false, tasks: [task('work', () => 1)] });
    await store.saveDagDefinition(target.toDefinition());
    const create = triggerDagRunOperator('create', { triggerDagId: 'trigger_target', triggerRunId: 'child', logicalDate: date,
      runAfter: date, conf: '{"source":"parent"}', deferrable: false });
    const skip = triggerDagRunOperator('skip', { triggerDagId: 'trigger_target', triggerRunId: 'child', logicalDate: date,
      skipWhenAlreadyExists: true, deferrable: false }).dependsOn(create);
    const duplicate = triggerDagRunOperator('duplicate', { triggerDagId: 'trigger_target', triggerRunId: 'child', logicalDate: date,
      deferrable: false }).dependsOn(create);
    const parent = new DAG({ dagId: 'trigger_parent', tasks: [create, skip, duplicate] });
    const result = await executor.run(parent, { runId: 'parent' });
    const states = Object.fromEntries(result.taskInstances.map((instance) => [instance.taskId, instance.state]));
    assert.deepEqual(states, { create: 'success', skip: 'skipped', duplicate: 'failed' });
    assert.deepEqual((await store.getDagRunRecord('trigger_target', 'child')).conf, { source: 'parent' });
    assert.throws(() => triggerDagRunOperator('bad', { pokeIntervalMs: 0 }), /pokeIntervalMs/);
  } finally { await store.close(); }
});

test('YAML trigger and marker dates render into their target arguments', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const executor = new LocalExecutor({ metadataStore: store });
  try {
    const target = new DAG({ dagId: 'target', isPausedUponCreation: false, tasks: [task('work', () => 1)] });
    await store.saveDagDefinition(target.toDefinition());
    const [parent] = parseYamlDags('/tmp/trigger.yaml', JSON.stringify({
      $schema: 'https://airflow.apache.org/schemas/dag/2026-10-30.json', dag_id: 'yaml_dates',
      params: { date: '2026-01-03T00:00:00.000Z' }, tasks: [
        { id: 'trigger', uses: 'TriggerDagRunOperator', with: {
          trigger_dag_id: 'target', trigger_run_id: 'child', logical_date: { $t: '{{ params.date }}' },
        } },
        { id: 'marker', uses: 'ExternalTaskMarker', with: {
          external_dag_id: 'target', external_task_id: 'work', logical_date: { $t: '{{ params.date }}' },
        } },
      ],
    }));
    const result = await executor.run(parent, { runId: 'run', logicalDate: new Date('2026-01-01T00:00:00Z') });
    assert.equal(result.dagRun.state, 'success', JSON.stringify(result.taskInstances));
    assert.equal((await store.getDagRun('target', 'child')).logicalDate.toISOString(), '2026-01-03T00:00:00.000Z');
    const attempts = await store.getTaskInstanceAttempts('yaml_dates', 'run', 'marker');
    assert.equal(attempts.at(-1).result.logicalDate, '2026-01-03T00:00:00.000Z');
  } finally { await store.close(); }
});
