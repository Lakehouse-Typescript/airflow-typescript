import assert from 'node:assert/strict';
import test from 'node:test';
import {
  AsyncCallback, AssetAndTimeSchedule, asset, CronTriggerTimetable, DAG, DeadlineAlert, DeadlineReference, Label,
  SyncCallback, task, taskGroup,
} from '../dist/index.js';
import {
  deserializeDAGDefinition, getDagDefinitionRuntimeLimitations, normalizeLegacyDagDefinition,
} from '../dist/dag-serialization.js';

function definition() {
  const setup = task('setup', () => 1).asSetup();
  const loop = taskGroup('group', () => task('work', () => 2))
    .loop({ maxIterations: 2, until: () => true });
  const cleanup = task('cleanup', () => 3).dependsOn(Label.of('finished').on(loop)).asTeardown({ setups: setup });
  return new DAG({
    dagId: 'serialization', tasks: [setup, loop, cleanup], tags: ['report'],
    deadline: [
      new DeadlineAlert({ name: 'sync', reference: DeadlineReference.DAGRUN_QUEUED_AT, intervalMs: 10,
        callback: new SyncCallback(() => {}, { kwargs: { channel: 'ops' }, executor: 'local' }) }),
      new DeadlineAlert({ name: 'async', reference: DeadlineReference.DAGRUN_LOGICAL_DATE, intervalMs: 20,
        callback: new AsyncCallback(() => {}, { queue: 'alerts' }) }),
    ],
  }).toDefinition();
}

test('serialized groups, loop gates, labels and deadlines retain their metadata', () => {
  const original = definition();
  const restored = deserializeDAGDefinition(structuredClone(original)).toDefinition();
  assert.deepEqual(restored.taskGroups, original.taskGroups);
  assert.deepEqual(restored.edgeInfo, original.edgeInfo);
  assert.deepEqual(restored.deadline, original.deadline);
  assert.deepEqual(restored.tasks.find((item) => item.taskId === 'cleanup').teardownSetupTaskIds, ['setup']);
});

test('serialized DAGs reject inconsistent graph references', () => {
  const original = definition();
  const cases = [
    [(d) => d.tasks.push(d.tasks[0]), /duplicate task IDs/],
    [(d) => d.taskGroups[0].taskIds.push('missing'), /missing task "missing"/],
    [(d) => d.taskGroups[0].childGroupIds.push('missing'), /missing task group "missing"/],
    [(d) => d.tasks.find((item) => item.taskId === 'cleanup').upstreamTaskIds.push('missing'), /depends on missing task/],
    [(d) => d.tasks.find((item) => item.taskId === 'cleanup').teardownSetupTaskIds.push('missing'), /references missing setup/],
    [(d) => { d.taskGroups[0].loop.gateTaskId = 'wrong'; }, /terminal task/],
    [(d) => { d.edgeInfo = { unknown: {} }; }, /unknown upstream node/],
    [(d) => { d.edgeInfo = { setup: null }; }, /must be an object/],
    [(d) => { d.edgeInfo = { setup: { cleanup: null } }; }, /must be an object/],
    [(d) => { d.edgeInfo = { setup: { cleanup: { label: 42 } } }; }, /must be a string/],
    [(d) => { d.edgeInfo = { setup: { missing: { label: 'ready' } } }; }, /unknown downstream node/],
  ];
  for (const [mutate, message] of cases) {
    const changed = structuredClone(original);
    mutate(changed);
    assert.throws(() => deserializeDAGDefinition(changed), message);
  }
  const unlabeled = structuredClone(original);
  unlabeled.edgeInfo = { setup: { missing: { label: null } } };
  assert.doesNotThrow(() => deserializeDAGDefinition(unlabeled));
});

test('legacy definitions normalize owners and tags and report runtime limitations', () => {
  const original = definition();
  const legacy = structuredClone(original);
  delete legacy.owners;
  delete legacy.disableBundleVersioning;
  legacy.tags = ['report', 'report'];
  delete legacy.tasks[0].owner;
  legacy.tasks[1].owner = 'ops, data, ops';
  const normalized = normalizeLegacyDagDefinition(legacy);
  assert.deepEqual(normalized.owners, ['airflow', 'ops', 'data']);
  assert.deepEqual(normalized.tags, ['report']);
  assert.equal(normalized.disableBundleVersioning, false);
  assert.deepEqual(getDagDefinitionRuntimeLimitations(original), []);
  assert.deepEqual(getDagDefinitionRuntimeLimitations({ ...original, serializationVersion: 0 }),
    ['a current serialized DAG definition']);
  assert.deepEqual(getDagDefinitionRuntimeLimitations({
    ...original, scheduleDescription: 'custom', timetableDefinition: null, assetScheduleDefinition: null,
  }), ['a timetable without a serialized definition']);
});

test('asset and time schedules require both serialized components', () => {
  const data = asset('test://orders');
  const dag = new DAG({ dagId: 'asset_time', schedule: new AssetAndTimeSchedule({ assets: data, timetable: new CronTriggerTimetable('@daily') }),
    tasks: [task('work', () => 1)] });
  const original = dag.toDefinition();
  assert.deepEqual(deserializeDAGDefinition(original).toDefinition().assetTimeMode, original.assetTimeMode);
  assert.throws(() => deserializeDAGDefinition({ ...original, assetScheduleDefinition: null }), /requires both/);
  assert.throws(() => deserializeDAGDefinition({ ...original, timetableDefinition: null }), /requires both/);
});

test('serialized loop gates reject missing groups, inconsistent identities and dangling dependencies', () => {
  const group = taskGroup('group', () => task('work', () => 1))
    .loop({ maxIterations: 2, until: () => true });
  const original = new DAG({ dagId: 'loop_snapshot',
    tasks: [group, task('after', () => 2).dependsOn(group)] }).toDefinition();
  const cases = [
    [(definition) => {
      definition.taskGroups[0].parentGroupId = 'missing';
      definition.tasks = [];
    }, /loop references missing task group/],
    [(definition) => {
      const group = definition.taskGroups[0];
      group.loop.gateTaskId = 'group.missing';
      group.taskIds = group.taskIds.filter((id) => id !== 'group.until');
    }, /invalid gate task/],
    [(definition) => {
      definition.taskGroups[0].taskIds = definition.taskGroups[0].taskIds.filter((id) => id !== 'group.until');
      Object.assign(definition.tasks.find((item) => item.taskId === 'group.until'), {
        groupPath: null, taskIdPrefix: null, loopGate: false, loopGroupId: null,
      });
    }, /duplicate loop gate task ID/],
    [(definition) => {
      definition.taskGroups = [];
      const after = definition.tasks.find((item) => item.taskId === 'after');
      definition.tasks = [
        { ...after, taskId: 'gate', loopGate: true, upstreamTaskIds: [] },
        { ...after, upstreamTaskIds: ['gate'] },
      ];
    }, /depends on missing loop gate/],
  ];
  for (const [mutate, message] of cases) {
    const changed = structuredClone(original);
    mutate(changed);
    assert.throws(() => deserializeDAGDefinition(changed), message);
  }
});
