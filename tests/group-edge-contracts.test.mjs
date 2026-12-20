import assert from 'node:assert/strict';
import test from 'node:test';
import { DAG, Label, LocalExecutor, task, taskGroup } from '../dist/index.js';

test('group dependencies retain labels in both directions', () => {
  const first = taskGroup('first', () => task('work', () => 1));
  const middle = taskGroup('middle', () => task('work', () => 2));
  const last = taskGroup('last', () => task('work', () => 3));
  middle.after(Label.of('ready').on(first)).before(Label.of('publish').on(last));
  const dag = new DAG({ dagId: 'labeled_groups', tasks: [first, middle, last] });
  assert.deepEqual(dag.toDefinition().edgeInfo, {
    'first.downstream_join_id': { 'middle.upstream_join_id': { label: 'ready' } },
    'middle.downstream_join_id': { 'last.upstream_join_id': { label: 'publish' } },
  });
  assert.throws(() => middle.after(first), /already part of DAG/);
});

test('nested loops are rejected whichever group is configured first', () => {
  const make = () => {
    let inner;
    const outer = taskGroup('outer', () => {
      inner = taskGroup('inner', () => task('work', () => 1));
    });
    return { outer, inner };
  };
  const first = make();
  first.inner.loop({ maxIterations: 2 });
  assert.throws(() => first.outer.loop({ maxIterations: 2 }), /cannot contain another loop/);

  const second = make();
  second.outer.loop({ maxIterations: 2 });
  second.inner.loop({ maxIterations: 2 });
  assert.throws(() => new DAG({ dagId: 'nested_loops', tasks: [second.outer] }), /cannot contain another loop/);
});

test('loops may be nested inside multiple ordinary groups', async () => {
  let loop;
  const outer = taskGroup('outer', () => {
    taskGroup('middle', () => {
      loop = taskGroup('inner', () => task('work', () => 7));
    });
  });
  loop.loop({ maxIterations: 2 });
  const dag = new DAG({ dagId: 'nested_ordinary_groups', tasks: [outer] });
  const result = await new LocalExecutor().run(dag, { runId: 'run' });
  assert.equal(result.dagRun.state, 'success');
  assert.ok(result.taskInstances.some(instance => instance.result === 7));
});
