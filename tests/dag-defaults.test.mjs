import assert from 'node:assert/strict';
import test from 'node:test';
import { DagBuilder, DAG, LocalExecutor, task, taskGroup } from '../dist/index.js';
import { deserializeDAGDefinition } from '../dist/dag-serialization.js';

test('DAG defaults flow through groups and explicit task options', async () => {
  const calls = [];
  const group = taskGroup('group', () => {
    const inherited = task('inherited', () => 1);
    const override = task('override', () => 2, { retries: 0, dependsOnPast: false });
    return { inherited, override };
  }, { defaultArgs: { retries: 3 } });
  const mapped = task('mapped', (_, { value }) => value).expand({ value: [1, 2] });
  const dag = new DAG({ dagId: 'defaults', tasks: [group, mapped], defaultArgs: {
    retries: 2, dependsOnPast: true, onSuccessCallback: ({ taskId }) => { calls.push(taskId); },
  } });
  assert.equal(group.value.inherited.retries, 3);
  assert.equal(group.value.override.retries, 0);
  assert.equal(group.value.override.dependsOnPast, false);
  assert.equal(mapped.retries, 2);
  assert.equal(mapped.dependsOnPast, true);
  const definition = dag.toDefinition();
  assert.equal('onSuccessCallback' in definition.defaultArgs, false);
  const restored = deserializeDAGDefinition(JSON.parse(JSON.stringify(definition))).toDefinition();
  assert.equal(restored.tasks.find((item) => item.taskId === 'group.override').dependsOnPast, undefined);
  const byId = (tasks) => JSON.parse(JSON.stringify(tasks)).sort((a, b) => a.taskId.localeCompare(b.taskId));
  assert.deepEqual(byId(restored.tasks), byId(definition.tasks));
  const result = await new LocalExecutor().run(dag, { runId: 'run' });
  assert.equal(result.dagRun.state, 'success');
  assert.equal(calls.filter((id) => id === 'mapped').length, 2);
  assert.ok(calls.includes('group.inherited'));
});

test('fluent DAG tasks inherit defaults and explicit options win', () => {
  const builder = new DagBuilder('fluent_defaults', { defaultArgs: { retries: 4, waitForDownstream: true } });
  const inherited = builder.task('inherited', () => 1)();
  const explicit = builder.task('explicit', () => 2, { retries: 1, waitForDownstream: false })();
  builder.build();
  assert.equal(inherited.retries, 4);
  assert.equal(inherited.dependsOnPast, true);
  assert.equal(explicit.retries, 1);
  assert.equal(explicit.dependsOnPast, false);
});

test('inherited options validate with mapped tasks', () => {
  const source = task('source', () => [1]);
  const mapped = task('mapped', () => 1).expand({ value: source.output });
  assert.throws(() => new DAG({ dagId: 'invalid_defaults', tasks: [source, mapped],
    defaultArgs: { triggerRule: 'always' } }), /Task-generated mapping/);
  assert.throws(() => new DAG({ dagId: 'invalid_retry', tasks: [task('work', () => 1)],
    defaultArgs: { retries: -1 } }), /retries/);
});
