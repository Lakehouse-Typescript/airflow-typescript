import assert from 'node:assert/strict';
import test from 'node:test';
import { DAG, task } from '../dist/index.js';
import { Task, TaskOutput } from '../dist/task.js';

test('DAG construction checks graph ownership, cycles and setup rules', () => {
  const make = (tasks, options = {}) => new DAG({ dagId: 'graph', tasks, ...options });
  assert.throws(() => make([task('a', () => 1), task('a', () => 2)]), /duplicate task ID/);
  const outside = task('outside', () => 1);
  assert.throws(() => make([task('inside', () => 1).dependsOn(outside)]), /not in DAG/);
  const a = task('a', () => 1);
  const b = task('b', () => 2).dependsOn(a);
  a.dependsOn(b);
  assert.throws(() => make([a, b]), /dependency cycle/);
  assert.throws(() => a.dependsOn(a), /itself/);
  const setup = task('setup', () => 1).asSetup();
  assert.throws(() => make([setup, task('work', () => 1, { triggerRule: 'all_done' }).dependsOn(setup)]), /Setup tasks/);
  const cleanup = task('cleanup', () => 1).asTeardown({ setups: setup });
  assert.throws(() => make([cleanup]), /not in DAG/);
  assert.throws(() => make([task('work', () => 1, { triggerRule: 'all_done' })], { failFast: true }), /Fail-fast/);
  assert.throws(() => make([], { dagId: 'bad..id' }), /consecutive dots/);
  assert.throws(() => make([{}]), /Task or TaskGroup/);
});

test('control flow targets must exist and be directly downstream', () => {
  const check = (flow, targets = []) => {
    const controller = task('controller', () => true);
    controller.configureControlFlow(flow);
    return new DAG({ dagId: 'control', tasks: [controller, ...targets.map((id) => task(id, () => 1))] });
  };
  assert.throws(() => check({ kind: 'condition', whenTrueTaskId: null, whenFalseTaskId: null }), /true branch/);
  assert.throws(() => check({ kind: 'condition', whenTrueTaskId: 'yes', whenFalseTaskId: 'yes' }), /same task/);
  assert.throws(() => check({ kind: 'condition', whenTrueTaskId: 'missing', whenFalseTaskId: null }), /unknown task/);
  assert.throws(() => check({ kind: 'condition', whenTrueTaskId: 'yes', whenFalseTaskId: null }, ['yes']), /directly/);
  assert.throws(() => check({ kind: 'switch', targetTaskIds: [] }), /at least one case/);
  assert.throws(() => check({ kind: 'switch', targetTaskIds: [1] }), /strings/);
  assert.throws(() => check({ kind: 'switch', targetTaskIds: ['a', 'a'] }), /unique/);
  assert.throws(() => check({ kind: 'unknown' }), /definition is invalid/);
});

test('task mapping validates outputs, serialized inputs and partial values', () => {
  assert.throws(() => new TaskOutput(null), /require a Task/);
  const source = task('source', () => [1]);
  assert.throws(() => new TaskOutput(source, ''), /keys/);
  assert.throws(() => source.expand({ value: source.output }), /own output/);
  assert.throws(() => source.expand({ value: source.output.map((value) => value) }), /own output/);
  assert.throws(() => source.expandKwargs(source.output), /own output/);
  assert.throws(() => task('always', () => 1, { triggerRule: 'always' }).expand({ value: source.output }), /always/);
  assert.throws(() => task('mapped', () => 1).expand(null), /object/);
  assert.throws(() => task('mapped', () => 1).expandKwargs([new Date()]), /plain object/);
  assert.throws(() => task('partial', () => 1).partial([]), /object/);
  assert.throws(() => task('partial', () => 1).partial(new Date()), /plain object/);
  assert.throws(() => task('partial', () => 1).partial({ value: Infinity }), /JSON serializable/);
  const circular = {};
  circular.self = circular;
  assert.throws(() => task('partial', () => 1).partial(circular), /JSON serializable/);
  const restored = (definition, inputs) => new Task('restored', () => 1, {}, {
    mappingInputDefinitions: [definition], ...(inputs === undefined ? {} : { mappingInputs: inputs }),
  });
  assert.throws(() => restored({ kind: 'argument', parameter: 'value', sourceTaskId: 'missing' })
    .resolveSerializedMappingInputs(new Map()), /missing task/);
  assert.throws(() => restored({ kind: 'kwargs', values: [1] }).resolveSerializedMappingInputs(new Map()), /objects/);
  assert.throws(() => restored({ kind: 'kwargs', values: [] }, [{ kind: 'kwargs', values: [] }])
    .resolveSerializedMappingInputs(new Map()), /cannot combine/);
  const valid = restored({ kind: 'kwargs', sourceTaskId: 'source' });
  valid.resolveSerializedMappingInputs(new Map([['source', source]]));
  assert.equal(valid.mappingInputs[0].output.task, source);
});
