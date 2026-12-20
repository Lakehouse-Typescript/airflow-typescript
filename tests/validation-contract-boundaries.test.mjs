import assert from 'node:assert/strict';
import test from 'node:test';
import { collectAirflowPlugins, DAG, RetryRule, task, taskGroup, TaskMappingExpression } from '../dist/index.js';
import { deserializeDAGDefinition } from '../dist/dag-serialization.js';

test('plugin string lists and retry rules validate their entries', () => {
  assert.throws(() => collectAirflowPlugins([{ name: 'reports', flaskBlueprints: 'reports' }]),
    /flaskBlueprints must be an array/);
  assert.throws(() => collectAirflowPlugins([{ name: 'reports', listeners: [''] }]), /listeners.*non-empty string/);
  assert.throws(() => new RetryRule({ exception: Error, action: 'unknown' }), /Invalid retry action/);
});

test('serialized task groups cannot contain the same task twice', () => {
  const group = taskGroup('group', () => task('work', () => 1));
  const definition = structuredClone(new DAG({ dagId: 'duplicate_group_task', tasks: [group] }).toDefinition());
  definition.taskGroups[0].taskIds.push('group.work');
  assert.throws(() => deserializeDAGDefinition(definition), /duplicate task ID "group.work"/);
});

test('mapping accepts objects with a null prototype', () => {
  const source = task('source', () => 1);
  const expression = TaskMappingExpression.from(source.output);
  const values = Object.assign(Object.create(null), { first: 1, second: 2 });
  assert.deepEqual(expression.plans(() => values, 10), [
    { kind: 'value', value: ['first', 1] }, { kind: 'value', value: ['second', 2] },
  ]);
});
