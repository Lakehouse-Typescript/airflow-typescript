import assert from 'node:assert/strict';
import test from 'node:test';
import { createSqliteMetadataStore, DAG, LocalExecutor, LoopDecision, mappedTaskGroup, mappedTaskGroupKwargs, task, taskGroup }
  from '../dist/index.js';

test('loop gates record decisions and report nonconvergence at the iteration limit', async () => {
  const cases = [
    { id: 'stop', until: () => new LoopDecision({ stop: true, reason: 'ready' }), state: 'success' },
    { id: 'boolean', until: () => false, error: /without stopping\./ },
    { id: 'reason', until: () => new LoopDecision({ stop: false, reason: 'still pending' }), error: /still pending/ },
    { id: 'invalid', until: () => 'yes', error: /must return a boolean or LoopDecision/ },
  ];
  for (const { id, until, state, error } of cases) {
    const store = createSqliteMetadataStore(':memory:');
    try {
      const loop = taskGroup('loop', () => task('step', ({ loop }) => loop.index)).loop({ maxIterations: 2, until });
      const result = await new LocalExecutor({ metadataStore: store }).run(new DAG({ dagId: id, tasks: [loop] }));
      assert.equal(result.dagRun.state, state ?? 'failed');
      const gates = result.taskInstances.filter((item) => item.taskId === loop.loopDefinition.gateTaskId);
      if (error) {
        assert.equal(gates.at(-1).state, 'failed');
        assert.match(gates.at(-1).error.message, error);
      } else {
        assert.equal(gates[0].state, 'success');
      }
    } finally { await store.close(); }
  }
});

test('task groups validate loop definitions and keep gate IDs distinct', async () => {
  assert.throws(() => taskGroup('bad', null), /builder function/);
  assert.throws(() => taskGroup('bad', () => {}, { prefixGroupId: 'yes' }), /prefixGroupId/);
  assert.throws(() => taskGroup('bad', () => {}, { tooltip: 1 }), /tooltip/);
  assert.throws(() => new LoopDecision({ stop: 'yes' }), /stop/);
  assert.throws(() => new LoopDecision({ stop: true, reason: 2 }), /reason/);
  assert.throws(() => new LoopDecision({ stop: true, reason: 'é'.repeat(257) }), /512/);
  const group = taskGroup('loop', () => task('__loop_gate', () => 1));
  assert.throws(() => group.loop({ maxIterations: 0 }), /maxIterations/);
  assert.throws(() => group.loop({ maxIterations: 1, until: false }), /until/);
  group.loop({ maxIterations: 1 });
  assert.equal(group.loopDefinition.gateTaskId, 'loop.__loop_gate__1');
  assert.throws(() => group.loop({ maxIterations: 1 }), /already has a loop/);
  await assert.rejects(group.loopGateTask.invoke({}), /without loop context/);
  const disconnected = taskGroup('disconnected', () => {
    task('one', () => 1);
    task('two', () => 2);
  });
  assert.throws(() => disconnected.loop({ maxIterations: 2 }), /exactly one terminal/);
  assert.throws(() => group.dependsOn(group), /itself/);
  assert.throws(() => disconnected.dependsOn(disconnected.tasks[0]), /own tasks/);
  assert.throws(() => disconnected.dependsOn({}), /dependencies must be tasks or TaskGroups/);
});

test('mapped groups require unique keywords and cannot be looped', () => {
  const build = () => task('work', () => 1);
  for (const keys of [[], ['value', 'value']]) {
    assert.throws(() => mappedTaskGroupKwargs('mapped', keys, [], build), /nonempty and unique/);
  }
  const group = mappedTaskGroup('mapped', { value: [1] }, build);
  assert.throws(() => group.loop({ maxIterations: 2 }), /cannot contain a mapped group/);
});
