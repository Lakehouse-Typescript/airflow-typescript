import assert from 'node:assert/strict';
import test from 'node:test';
import { DagBuilder, DAG, Label, LocalExecutor, task, taskGroup } from '../dist/index.js';

test('DAG authoring rejects nested loops and external dependencies', () => {
  assert.throws(() => taskGroup('outer', () => {
    return taskGroup('inner', () => task('work', () => 1)).loop({ maxIterations: 2 });
  }).loop({ maxIterations: 2 }), /cannot contain another loop/);

  const setup = task('setup', () => 1).asSetup();
  const cleanup = task('cleanup', () => 1).asTeardown({ setups: setup });
  assert.throws(() => new DAG({ dagId: 'external_setup', tasks: [cleanup] }), /not in DAG/);

  const first = task('first', () => 1);
  const second = task('second', () => 2);
  first.before(Label.of('ready').on(second));
  assert.throws(() => new DAG({ dagId: 'external_edge', tasks: [first] }), /outside this DAG/);
});

test('fluent inputs and branches report invalid references', async () => {
  const builder = new DagBuilder('authoring_edges');
  assert.throws(() => builder.taskGroup('group.with.dot'), /only letters/);
  const input = builder.task('input', ({ value }) => value);
  const circular = [];
  circular.push(circular);
  assert.throws(() => input({ value: circular }), /circular/);
  assert.throws(() => input({}, {}), /one named input/);
  assert.throws(() => input({ value: task('foreign', () => 1) }), /must belong/);
  const value = input({ value: 1 });
  const condition = builder.if(() => true, { taskId: 'condition' });
  assert.throws(() => condition.then(condition.task), /cannot select itself/);
  condition.then(value);
  assert.throws(() => condition.then(value), /already has a true branch/);
  assert.throws(() => task('mapped', () => 1).expand({ 'bad-name': [1] }), /valid identifier/);
  const branch = builder.switch(() => 42, { taskId: 'choose' });
  branch.case(value);
  const result = await new LocalExecutor().run(builder.build(), { runId: 'run' });
  assert.equal(result.dagRun.state, 'failed');
  assert.match(result.taskInstances.find((item) => item.taskId === 'choose').error.message, /must return a task/);
});
