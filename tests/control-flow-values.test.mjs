import assert from 'node:assert/strict';
import test from 'node:test';
import { branch, DAG, LocalExecutor, shortCircuit, task, taskGroup } from '../dist/index.js';

test('short circuits apply Python truth values and downstream trigger rules', async () => {
  const falsy = [null, undefined, false, 0, NaN, 0n, '', [], {}, Object.create(null), new Map(), new Set(),
    new Uint8Array(0), new ArrayBuffer(0)];
  const truthy = [true, 1, -1, Infinity, 1n, '0', [0], { value: 0 }, new Map([['x', 0]]), new Set([0]),
    new Uint8Array([0]), new Date(0)];
  for (const [values, allowed] of [[falsy, false], [truthy, true]]) {
    for (const value of values) {
      const gate = shortCircuit('gate', () => value, { doXcomPush: false });
      const direct = task('direct', () => 1, { triggerRule: 'all_done' }).dependsOn(gate);
      const indirect = task('indirect', () => 2, { triggerRule: 'all_done' }).dependsOn(direct);
      const result = await new LocalExecutor().run(new DAG({ dagId: 'truth', tasks: [gate, direct, indirect] }));
      assert.equal(result.taskInstances.find((item) => item.taskId === 'direct').state, allowed ? 'success' : 'skipped');
      assert.equal(result.taskInstances.find((item) => item.taskId === 'indirect').state, allowed ? 'success' : 'skipped');
    }
  }
  const gate = shortCircuit('gate', () => false, { ignoreDownstreamTriggerRules: false });
  const direct = task('direct', () => 1, { triggerRule: 'all_done' }).dependsOn(gate);
  const indirect = task('indirect', () => 2, { triggerRule: 'all_done' }).dependsOn(direct);
  const result = await new LocalExecutor().run(new DAG({ dagId: 'rules', tasks: [gate, direct, indirect] }));
  assert.equal(result.taskInstances.find((item) => item.taskId === 'direct').state, 'skipped');
  assert.equal(result.taskInstances.find((item) => item.taskId === 'indirect').state, 'success');
});

test('branches select groups and multiple paths and report invalid selections', async () => {
  for (const [selection, expected] of [
    [null, ['skipped', 'skipped']], [[], ['skipped', 'skipped']],
    [['left', 'right'], ['success', 'success']],
    [12, null], [[''], null], [['missing'], null],
  ]) {
    const controller = branch('route', () => selection);
    const left = task('left', () => 1).dependsOn(controller);
    const other = task('right', () => 2).dependsOn(controller);
    const result = await new LocalExecutor().run(new DAG({ dagId: 'branches', tasks: [controller, left, other] }));
    if (expected === null) assert.equal(result.taskInstances.find((item) => item.taskId === 'route').state, 'failed');
    else {
      assert.deepEqual(['left', 'right'].map((id) => result.taskInstances.find((item) => item.taskId === id).state), expected);
    }
  }
  const choose = branch('choose', () => 'group');
  const group = taskGroup('group', () => task('left', () => 1).dependsOn(choose));
  const right = task('right', () => 2).dependsOn(choose);
  const grouped = await new LocalExecutor().run(new DAG({ dagId: 'grouped', tasks: [choose, group, right] }));
  assert.equal(grouped.taskInstances.find((item) => item.taskId === 'group.left').state, 'success');
  assert.equal(grouped.taskInstances.find((item) => item.taskId === 'right').state, 'skipped');
});

test('a branch rejects a group with a root outside its direct downstream tasks', async () => {
  const route = branch('route', () => 'group');
  const group = taskGroup('group', () => {
    task('connected', () => 1).dependsOn(route);
    task('independent', () => 2);
  });
  const result = await new LocalExecutor().run(new DAG({ dagId: 'partial_group', tasks: [route, group] }));
  const instance = result.taskInstances.find((item) => item.taskId === 'route');
  assert.equal(instance.state, 'failed');
  assert.match(instance.error.message, /"group" is not directly downstream/);
});
