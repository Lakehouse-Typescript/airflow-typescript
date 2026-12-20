import assert from 'node:assert/strict';
import test from 'node:test';
import { DAG, LocalExecutor, task, taskGroup } from '../dist/index.js';
import { deserializeDAGDefinition } from '../dist/dag-serialization.js';

test('static keyword mapping preserves partial arguments and serialized definitions', async () => {
  const mapped = task('mapped', (_, args) => args).partial({ fixed: true })
    .expandKwargs([{ value: 1 }, { value: 2 }]);
  const empty = task('empty', () => assert.fail('empty mapping ran')).expandKwargs([]);
  const dag = new DAG({ dagId: 'keyword_mapping', tasks: [mapped, empty] });
  const definition = JSON.parse(JSON.stringify(dag.toDefinition()));
  const restored = deserializeDAGDefinition(definition).toDefinition();
  assert.deepEqual(JSON.parse(JSON.stringify(restored.tasks)), definition.tasks);
  const result = await new LocalExecutor().run(dag);
  assert.equal(result.dagRun.state, 'success');
  assert.deepEqual(result.taskInstances.filter((item) => item.taskId === 'mapped').map((item) => item.result),
    [{ fixed: true, value: 1 }, { fixed: true, value: 2 }]);
  assert.equal(result.taskInstances.find((item) => item.taskId === 'empty').state, 'skipped');
  const source = task('source', () => []);
  assert.throws(() => source.expandKwargs(source.output.map((value) => ({ value }))), /own output/);
  assert.throws(() => task('always', () => 1, { triggerRule: 'always' })
    .expandKwargs(source.output.map((value) => ({ value }))), /always/);
  assert.throws(() => task('already_mapped', () => 1).expand({ value: [1] })
    .expandKwargs([]), /already has mapped arguments/);
});

test('dependencies leaving a loop wait for its final gate', async () => {
  const events = [];
  let step;
  const loop = taskGroup('loop', () => {
    step = task('step', ({ loop }) => { events.push('step_' + loop.index); return loop.index; });
    return step;
  }).loop({ maxIterations: 3, until: ({ index }) => index === 3 });
  const after = task('after', () => { events.push('after'); }).dependsOn(step);
  const dag = new DAG({ dagId: 'loop_dependency', tasks: [loop, after] });
  assert.deepEqual(after.upstreamTasks.map((item) => item.taskId), [loop.loopDefinition.gateTaskId]);
  const result = await new LocalExecutor().run(dag);
  assert.equal(result.dagRun.state, 'success');
  assert.deepEqual(events, ['step_1', 'step_2', 'step_3', 'after']);
});
