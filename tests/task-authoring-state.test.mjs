import assert from 'node:assert/strict';
import test from 'node:test';
import { DagBuilder, mappedTaskGroup, Task, task, taskGroup } from '../dist/index.js';
import { MAPPED_GROUP_ARGUMENTS } from '../dist/mapped-group-input.js';

test('task construction validates teardown and restored runtime settings', () => {
  assert.throws(() => task('bad id', () => 1), /task ID/i);
  assert.throws(() => task('cleanup', () => 1, { teardown: true, triggerRule: 'all_done' }), /teardown.*trigger rule/i);
  assert.throws(() => new Task('work', () => 1, {}, { externalClearMarkerDepth: 0 }), /recursion depth/i);
  for (const flag of ['retryPolicyInBundle', 'templateMacrosInBundle', 'templateFiltersInBundle']) {
    assert.throws(() => new Task('work', () => 1, {}, { [flag]: 'yes' }), /capability flags/i);
  }
  const source = task('source', () => [1]);
  const mapped = task('mapped', () => 1).expand({ value: source.output });
  assert.throws(() => mapped.withArgumentResolver(async () => ({}), {}, []), /mapped arguments.*resolver/i);
});

test('fluent task factories and conditions validate their inputs and branches', () => {
  const dag = new DagBuilder('branches');
  assert.throws(() => dag.task('bad.id', () => 1), /only letters/i);
  const factory = dag.task('plain', () => 1);
  assert.throws(() => factory(null), /inputs must be an object/i);
  const plain = factory();
  assert.throws(() => factory(), /only be called once/i);
  const condition = dag.if(() => true, { taskId: 'condition' });
  assert.throws(() => condition.else(condition.task), /cannot select itself/i);
  condition.then(plain);
  assert.throws(() => condition.else(plain), /same task for both branches/i);
  const other = dag.task('other', () => 2)();
  condition.else(other);
  assert.throws(() => condition.else(other), /already has a false branch/i);
  assert.equal(dag.build().dagId, 'branches');
});

test('mapped group tasks reject missing and unexpected runtime inputs', async () => {
  const group = mappedTaskGroup('files', { value: [1] }, ({ value }) => task('read', () => 1).partial({ value }));
  const child = group.tasks[0];
  await assert.rejects(child.resolveGroupArguments({}), /group arguments are missing/i);
  await assert.rejects(child.resolveGroupArguments({ [MAPPED_GROUP_ARGUMENTS]: {} }), /unexpected or missing inputs/i);
  await assert.rejects(child.resolveGroupArguments({ [MAPPED_GROUP_ARGUMENTS]: { value: 1, extra: 2 } }), /unexpected or missing inputs/i);
  const resolved = await child.resolveGroupArguments({ ...child.partialArguments, [MAPPED_GROUP_ARGUMENTS]: { value: 1 } });
  assert.equal(resolved.value, 1);
});

test('mapped groups retain their mapping and reject inputs from their own tasks', () => {
  const group = mappedTaskGroup('files', { value: [1] }, () => task('read', () => 1));
  assert.ok(group.mappingTask);
  const plain = taskGroup('plain', () => task('read', () => 1));
  assert.equal(plain.mappingTask, null);
  const recursive = task('mapping', () => 1).expand({ value: plain.tasks[0].output });
  assert.throws(() => plain.configureMapping(recursive, ['value']), /cannot map over its own tasks/);
});

test('group task replacements reject stale references and repeated mappings', () => {
  taskGroup('group', () => {
    const original = task('work', () => 1);
    original.partial({ value: 1 });
    assert.throws(() => original.partial({ value: 2 }), /not registered in its TaskGroup/);
  });
  const mapped = mappedTaskGroup('mapped', { value: [1] }, () => task('read', () => 1));
  assert.throws(() => mapped.tasks[0].setGroupMapping('other', mapped.mappingTask, [], ['value']),
    /cannot be mapped inside a mapped task group/);
});
