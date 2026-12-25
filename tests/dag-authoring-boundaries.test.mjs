import assert from 'node:assert/strict';
import test from 'node:test';
import { asset, AssetWatcher, DagBuilder, DAG, eventTrigger, PartitionedAssetTimetable, task, taskGroup } from '../dist/index.js';

test('DAG schedules validate batching, watcher definitions and timetable limits', () => {
  const first = asset('test://orders');
  const second = asset('test://payments');
  const make = (options) => new DAG({ dagId: 'schedule', tasks: [task('work', () => 1)], ...options });
  assert.throws(() => make({ schedule: first, batchAssetEvents: 'yes' }), /batchAssetEvents.*boolean/);
  assert.throws(() => make({ schedule: first.and(second), batchAssetEvents: false }), /AND schedules/);
  const timetable = new PartitionedAssetTimetable({ assets: first, batchAssetEvents: true });
  assert.throws(() => make({ schedule: timetable, batchAssetEvents: false }), /must match/);
  assert.equal(make({ schedule: timetable, batchAssetEvents: true }).batchAssetEvents, true);
  assert.throws(() => make({ schedule: { description: 'custom', periodic: true, activeRunsLimit: 0,
    nextRunInfo: () => null } }), /activeRunsLimit/);

  const watched = (version) => asset('test://watched', {
    watchers: [new AssetWatcher('poll', eventTrigger('poll', { version }))],
  });
  const consistent = make({ tasks: [task('a', () => 1, { outlets: [watched(1)] }),
    task('b', () => 2, { inlets: [watched(1)] })] });
  assert.equal(consistent.assets[0].watchers.length, 1);
  assert.throws(() => make({ tasks: [task('a', () => 1, { outlets: [watched(1)] }),
    task('b', () => 2, { inlets: [watched(2)] })] }), /different trigger specifications/);
});

test('DAGs enforce group boundaries and loop result ownership', () => {
  const make = (tasks) => new DAG({ dagId: 'groups', tasks });
  const group = taskGroup('group', () => task('work', () => 1));
  assert.throws(() => make([group, group]), /duplicate TaskGroup ID/);
  assert.throws(() => make([group.tasks[0]]), /belongs to TaskGroup/);
  assert.throws(() => make([group, task('group.upstream_join_id', () => 1)]), /duplicate task or TaskGroup ID/);
  const loop = taskGroup('loop', () => task('work', () => [1], { returnsDagResult: true }))
    .loop({ maxIterations: 2 });
  assert.throws(() => make([loop]), /inside a TaskGroup loop cannot return a DAG result/);

  let step;
  const mappedLoop = taskGroup('loop', () => { step = task('work', () => [1]); })
    .loop({ maxIterations: 2 });
  const outside = task('outside', (_, args) => args.value).expand({ value: step.output });
  assert.throws(() => make([mappedLoop, outside]), /cannot map from loop task/);
});

test('task cloning preserves dependencies and setup relationships', () => {
  const setup = task('setup', () => 1);
  const cleanup = task('cleanup', () => 2).asTeardown({ setups: setup, onFailureFailDagRun: true });
  const clone = cleanup.partial({ value: 1 });
  assert.deepEqual(clone.upstreamTasks, [setup]);
  assert.deepEqual(clone.teardownSetupTasks, [setup]);
  assert.equal(clone.onFailureFailDagRun, true);
  const dag = new DAG({ dagId: 'sealed', tasks: [setup, clone] });
  assert.throws(() => clone.dependsOn(setup), /already part of DAG/);
  assert.throws(() => clone.replaceUpstreamTask(setup, task('other', () => 1)), /already part of DAG/);
  assert.throws(() => clone.asSetup(), /already part of DAG/);
  assert.equal(dag.getTask('cleanup'), clone);

  assert.throws(() => task('cleanup', () => 1).asTeardown({ onFailureFailDagRun: 1 }), /boolean/);
  assert.throws(() => task('cleanup', () => 1, { triggerRule: 'all_done' }).asTeardown(), /trigger rule/);
  const teardown = task('cleanup', () => 1).asTeardown();
  assert.throws(() => teardown.asSetup(), /both/);
  assert.throws(() => task('work', () => 1, { templateFields: [''] }), /non-empty field names/);
  assert.throws(() => task('work', () => 1).partial({ value: 1n }), /JSON serializable/);
});

test('fluent authoring validates group IDs and branch references', () => {
  const builder = new DagBuilder('authoring');
  assert.throws(() => builder.taskGroup('x'.repeat(201)), /200 characters/);
  const group = builder.taskGroup('group');
  const child = group.task('work', () => 1)();
  const condition = builder.if(() => true, { taskId: 'condition' });
  assert.throws(() => condition.then(group), /exactly one task/);
  condition.then(child).before(builder.task('end', () => 2)()).after(builder.task('start', () => 0)());
  const branch = builder.switch(() => child, { taskId: 'switch' });
  assert.throws(() => branch.case(group), /exactly one task/);
  branch.case(child).before(builder.task('finish', () => 3)()).after(builder.task('prepare', () => 0)());
  assert.equal(builder.build().dagId, 'authoring');
});

test('task factories validate inputs and condition branches', () => {
  const builder = new DagBuilder('inputs');
  assert.throws(() => builder.if(function check() { return true; }, null), /inputs must be an object/);
  const noInputs = builder.task('no_inputs', () => 1);
  assert.throws(() => noInputs(null), /inputs must be an object/);
  assert.throws(() => noInputs({}, {}), /one named input object/);
  const withInputs = builder.task('with_inputs', ({ value }) => value);
  assert.throws(() => withInputs(null), /inputs must be an object/);
  const first = noInputs();
  const condition = builder.if(() => true, { taskId: 'condition' });
  assert.throws(() => condition.else(first), /true branch/);
  condition.then(first);
  assert.throws(() => condition.else(first), /same task for both branches/);
});

test('DAG construction rejects external setups and nested loops added later', () => {
  const setup = task('setup', () => 1).asSetup();
  const cleanup = task('cleanup', () => 1).asTeardown({ setups: setup });
  assert.throws(() => new DAG({ dagId: 'external_setup', tasks: [cleanup] }), /not in DAG/);

  let inner;
  const outer = taskGroup('outer', () => {
    inner = taskGroup('inner', () => task('work', () => 1));
  });
  outer.loop({ maxIterations: 2 });
  inner.loop({ maxIterations: 2 });
  assert.throws(() => new DAG({ dagId: 'nested_loops', tasks: [outer] }), /cannot contain another loop/);
});
