import assert from 'node:assert/strict';
import { setTimeout as delay } from 'node:timers/promises';
import test from 'node:test';
import { createSqliteMetadataStore, DagBuilder, DAG, LocalExecutor, task } from '../dist/index.js';

test('direct mapping accepts objects and reports invalid keyword inputs', async () => {
  const source = task('source', () => ({ first: 1, second: 2 }));
  const invalid = task('invalid', () => assert.fail('invalid arguments ran')).expandKwargs(source.output);
  const entries = task('entries', (_, { value }) => value).expand({ value: source.output });
  const array = task('array', () => [1, { value: 2 }]);
  const nonObject = task('non_object', () => assert.fail('invalid arguments ran')).expandKwargs(array.output);
  const conflict = task('conflict', () => assert.fail('invalid arguments ran')).partial({ value: 1 })
    .expandKwargs(task('kwargs', () => [{ value: 2 }]).output);
  const kwargs = conflict.mappingInputs[0].output.task;
  const result = await new LocalExecutor().run(new DAG({ dagId: 'mapping_contracts',
    tasks: [source, invalid, entries, array, nonObject, kwargs, conflict] }));
  const byId = (id) => result.taskInstances.filter((instance) => instance.taskId === id);
  assert.deepEqual(byId('entries').map((instance) => instance.result), [['first', 1], ['second', 2]]);
  assert.match(byId('invalid')[0].error.message, /must be an array of argument objects/);
  assert.match(byId('non_object')[0].error.message, /must be a plain object/);
  assert.match(byId('conflict')[0].error.message, /both partial and mapped/);
});

test('conditions validate their return values and allow an absent else branch', async () => {
  for (const value of [false, true, 42]) {
    const builder = new DagBuilder('condition_contract');
    const condition = builder.if(() => value, { taskId: 'condition' });
    const yes = builder.task('yes', () => 1)();
    condition.then(yes);
    const result = await new LocalExecutor().run(builder.build());
    const get = (id) => result.taskInstances.find((instance) => instance.taskId === id);
    if (typeof value === 'boolean') {
      assert.equal(get('condition').state, 'success');
      assert.equal(get('yes').state, value ? 'success' : 'skipped');
    } else {
      assert.equal(get('condition').state, 'failed');
      assert.match(get('condition').error.message, /must return a boolean/);
    }
  }
});

test('switches reject declared DAG tasks outside their cases', async () => {
  const builder = new DagBuilder('switch_contract');
  const selected = builder.task('selected', () => 1)();
  const other = builder.task('other', () => 2)();
  builder.switch(() => other, { taskId: 'switch' }).case(selected);
  const result = await new LocalExecutor().run(builder.build());
  const failure = result.taskInstances.find((instance) => instance.taskId === 'switch');
  assert.equal(failure.state, 'failed');
  assert.match(failure.error.message, /expected one of: selected/);
});

test('a mapped task waits for its source even when one upstream has succeeded', { timeout: 15_000 }, async () => {
  const store = createSqliteMetadataStore(':memory:');
  let release;
  const gate = new Promise((resolve) => { release = resolve; });
  const calls = [];
  const source = task('source', async () => { await gate; return [2, 3]; });
  const ready = task('ready', () => true);
  const mapped = task('mapped', (_, { value }) => { calls.push(value); return value * 2; },
    { triggerRule: 'one_success' }).expand({ value: source.output }).dependsOn(ready);
  const dag = new DAG({ dagId: 'mapping_waits_for_source', tasks: [source, ready, mapped] });
  const executor = new LocalExecutor({ metadataStore: store });
  let running;
  try {
    running = executor.run(dag, { runId: 'run' });
    for (let attempt = 0; attempt < 500; attempt++) {
      if ((await store.getTaskInstance(dag.dagId, 'run', 'ready'))?.state === 'success' &&
          (await store.getTaskInstance(dag.dagId, 'run', 'source'))?.state === 'running') break;
      await delay(10);
    }
    assert.equal((await store.getTaskInstance(dag.dagId, 'run', 'ready'))?.state, 'success');
    assert.equal((await store.getTaskInstance(dag.dagId, 'run', 'source'))?.state, 'running');
    await delay(30);
    assert.deepEqual(calls, []);
    release();
    const result = await running;
    assert.equal(result.dagRun.state, 'success');
    assert.deepEqual(result.taskInstances.filter((item) => item.taskId === 'mapped').map((item) => item.result), [4, 6]);
  } finally {
    release();
    executor.cancelDagRun(dag.dagId, 'run');
    await running?.catch(() => {});
    await store.close();
  }
});
