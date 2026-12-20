import assert from 'node:assert/strict';
import test from 'node:test';
import { AsyncCallback, DAG, DeadlineAlert, DeadlineReference, task, taskGroup } from '../dist/index.js';
import { deserializeDAGDefinition } from '../dist/dag-serialization.js';

test('serialized callbacks and tasks require their pinned bundle', async () => {
  function stopLoop() { return true; }
  const group = taskGroup('loop', () => task('work', () => 1))
    .loop({ maxIterations: 2, until: stopLoop });
  const work = task('plain', () => 2, { onExecuteCallback() {} });
  const original = new DAG({ dagId: 'guards', tasks: [group, work], deadline: [
    new DeadlineAlert({ name: 'alert', reference: DeadlineReference.DAGRUN_QUEUED_AT, intervalMs: 0,
      callback: new AsyncCallback(() => {}) }),
  ] }).toDefinition();
  const legacy = structuredClone(original);
  for (const item of legacy.tasks) delete item.taskIdPrefix;
  const restored = deserializeDAGDefinition(legacy);
  const taskDefinition = restored.getTask('plain');
  assert.throws(() => taskDefinition.invoke({}), /Serialized DAG tasks must run/);
  assert.throws(() => taskDefinition.onExecuteCallbacks[0]({}), /Serialized DAG callbacks must run/);
  assert.throws(() => restored.deadline[0].callback.callback({}), /Serialized deadline callbacks must run/);
  const gateId = original.taskGroups.find((item) => item.groupId === 'loop').loop.gateTaskId;
  await assert.rejects(restored.getTask(gateId).invoke({ loop: { index: 1, maxIterations: 2 } }),
    /Serialized TaskGroup loop gates must run/);
});

test('serialized task groups preserve legacy IDs and reject inconsistent references', () => {
  const group = taskGroup('group', () => task('work', () => 1));
  const original = new DAG({ dagId: 'group_ids', tasks: [group] }).toDefinition();
  const legacy = structuredClone(original);
  delete legacy.tasks[0].taskIdPrefix;
  delete legacy.taskGroups[0].localGroupId;
  assert.equal(deserializeDAGDefinition(legacy).getTask('group.work').taskId, 'group.work');
  const duplicate = structuredClone(original);
  duplicate.taskGroups.push(duplicate.taskGroups[0]);
  assert.throws(() => deserializeDAGDefinition(duplicate), /duplicate task group/);
  const duplicateTask = structuredClone(original);
  duplicateTask.tasks.push(duplicateTask.tasks[0]);
  assert.throws(() => deserializeDAGDefinition(duplicateTask), /duplicate task IDs/);
  const inconsistent = structuredClone(original);
  inconsistent.taskGroups[0].localGroupId = 'other';
  assert.throws(() => deserializeDAGDefinition(inconsistent), /inconsistent group IDs/);
  const orphan = structuredClone(original);
  orphan.taskGroups = [];
  assert.throws(() => deserializeDAGDefinition(orphan), /was not constructed/);
});
