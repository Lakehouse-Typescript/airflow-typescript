import assert from 'node:assert/strict';
import test from 'node:test';
import { chain, DagBuilder, DAG, task, taskGroup } from '../dist/index.js';
import { deserializeDAGDefinition } from '../dist/dag-serialization.js';

test('DAGs reject group join collisions and nested loops', () => {
  const group = taskGroup('group', () => undefined);
  const collision = taskGroup('group.upstream_join_id', () => undefined);
  assert.throws(() => new DAG({ dagId: 'collision', tasks: [group, collision] }), /duplicate task or TaskGroup ID/);
  assert.throws(() => taskGroup('outer', () => taskGroup('inner', () => task('work', () => 1))
    .loop({ maxIterations: 2 })).loop({ maxIterations: 2 }), /cannot contain another loop/);
});

test('serialized task and group identities must agree', () => {
  const original = new DAG({ dagId: 'identity', tasks: [taskGroup('group', () => task('work', () => 1))] }).toDefinition();
  const wrongTask = structuredClone(original);
  wrongTask.tasks[0].taskIdPrefix = 'other';
  assert.throws(() => deserializeDAGDefinition(wrongTask), /inconsistent task or group IDs/);
  const wrongGroup = structuredClone(original);
  wrongGroup.taskGroups[0].localGroupId = 'other';
  assert.throws(() => deserializeDAGDefinition(wrongGroup), /inconsistent group IDs/);
});

test('fluent groups can be chained and conditions use distinct branches', () => {
  const builder = new DagBuilder('branches');
  assert.throws(() => builder.taskGroup('bad.group'), /only letters/);
  assert.throws(() => builder.taskGroup(''), /only letters/);
  const group = builder.taskGroup('group');
  const first = group.task('first', () => 1)();
  const last = builder.task('last', () => 2)();
  chain(group, last);
  assert.deepEqual(last.upstreamTasks.map((item) => item.taskId), [first.taskId]);
  const condition = builder.if(() => true, { taskId: 'condition' });
  condition.then(first);
  assert.throws(() => condition.else(first), /same task for both branches/);
  condition.else(last);
  assert.doesNotThrow(() => builder.build());
});
