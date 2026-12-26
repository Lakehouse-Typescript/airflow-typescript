import assert from 'node:assert/strict';
import test from 'node:test';
import { DAG, LocalExecutor, task } from '../dist/index.js';
import { createPriorityWeightLookup } from '../dist/priority-weights.js';
import { getSetupTaskIdsByTaskId, getTeardownScopeTaskIdsByTaskId } from '../dist/setup-teardown.js';

test('deep setup scopes walk only a linear number of edges, even in reverse declaration order', () => {
  const size = 10_000;
  let reads = 0;
  const nodes = Array.from({ length: size }, (_, i) => ({
    taskId: String(i), setup: i === 0, teardown: i === size - 1,
    get upstreamTaskIds() {
      assert.ok(++reads <= 12 * size, 'repeated traversal of the chain');
      return i === 0 ? [] : i === size - 1 ? [String(i - 1), '0'] : [String(i - 1)];
    },
  })).reverse();
  const setups = getSetupTaskIdsByTaskId(nodes);
  assert.deepEqual(setups.get('0'), []);
  assert.deepEqual(setups.get('5000'), ['0']);
  assert.deepEqual(setups.get('9999'), ['0']);
  const scope = getTeardownScopeTaskIdsByTaskId(nodes).get('9999');
  assert.equal(scope.length, size - 3);
  assert.ok(scope.includes('1') && scope.includes('9997'));
  assert.ok(!scope.includes('0') && !scope.includes('9998'));
});

test('overlapping setup scopes end at their own teardowns and exclude unrelated branches', () => {
  const global = task('global', () => 0).asSetup();
  const outer = task('outer', () => 1).dependsOn(global).asSetup();
  const inner = task('inner', () => 2).dependsOn(outer).asSetup();
  const work = task('work', () => 3).dependsOn(inner);
  const outside = task('outside', () => 4).dependsOn(inner);
  const first = task('first', () => 5).dependsOn(work).asTeardown({ setups: inner });
  const more = task('more', () => 6).dependsOn(first);
  const last = task('last', () => 7).dependsOn(more).asTeardown({ setups: [outer, inner] });
  const after = task('after', () => 8).dependsOn(last);
  const dag = new DAG({ dagId: 'scopes', tasks: [last, first, after, more, work, outside, inner, outer, global] });
  const setups = (id) => dag.getUpstreamSetupTasks(id).map((item) => item.taskId);
  assert.deepEqual(setups('inner'), ['global', 'outer']);
  assert.deepEqual(setups('work'), ['global', 'inner', 'outer']);
  assert.deepEqual(setups('first'), ['inner']);
  assert.deepEqual(setups('more'), ['global', 'inner', 'outer']);
  assert.deepEqual(setups('last'), ['outer', 'inner']);
  assert.deepEqual(setups('after'), ['global']);
  assert.deepEqual(setups('outside'), ['global']);
  assert.deepEqual(dag.getTeardownScopeTasks('last').map((item) => item.taskId), ['first', 'work']);
});

test('deep chain priorities are iterative and keep separate raw sums for each direction', () => {
  const size = 20_000;
  const tasks = Array.from({ length: size }, (_, i) => ({
    weightRule: i % 2 === 0 ? 'downstream' : 'upstream', priorityWeight: 1,
  }));
  let reads = 0;
  const weight = createPriorityWeightLookup(
    (id) => tasks[Number(id)],
    (id) => { reads++; return Number(id) > 0 ? [String(Number(id) - 1)] : []; },
    (id) => { reads++; return Number(id) < size - 1 ? [String(Number(id) + 1)] : []; },
  );
  assert.equal(weight('0'), size);
  assert.equal(weight(String(size - 1)), size);
  for (let i = 0; i < size; i++) assert.equal(weight(String(i)), i % 2 === 0 ? size - i : i + 1);
  assert.ok(reads <= size * 2);
});

test('the executor counts a shared dependency once and clamps only after the full sum', async () => {
  const order = [];
  const make = (id, priorityWeight, weightRule = 'downstream') =>
    task(id, () => { order.push(id); }, { priorityWeight, weightRule });
  const root = make('root', -2_147_483_647);
  const split = make('split', 2_147_483_647).dependsOn(root);
  const left = make('left', 1, 'absolute').dependsOn(split);
  const right = make('right', 2, 'absolute').dependsOn(split);
  const shared = make('shared', 4, 'upstream').dependsOn(left, right);
  const dag = new DAG({ dagId: 'priority', tasks: [
    make('lower', 6), root, split, left, right, shared, make('higher', 8),
  ] });
  const result = await new LocalExecutor({ maxConcurrency: 1 }).run(dag);
  assert.equal(result.dagRun.state, 'success');
  assert.deepEqual(order.slice(0, 2), ['higher', 'root']);
});
