import assert from 'node:assert/strict';
import test from 'node:test';
import { createSqliteMetadataStore, DAG, LocalExecutor, task } from '../dist/index.js';

test('task mutation validates timestamps and preserves newer instances', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const dag = new DAG({ dagId: 'task_boundaries', tasks: [task('first', () => 1), task('second', () => 2)] });
  try {
    await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    const first = await store.getTaskInstance(dag.dagId, 'run', 'first');
    const second = await store.getTaskInstance(dag.dagId, 'run', 'second');
    for (const change of [{ dagId: '' }, { runId: '' }, { taskId: '' }, { mapIndex: -2 },
      { mapIndex: 0.5 }, { tryNumber: -1 }, { tryNumber: NaN }, { updatedAt: new Date(NaN) },
      { updatedAt: 'yesterday' }]) {
      await assert.rejects(store.deleteTaskInstance({ ...first, ...change }));
    }
    assert.equal(await store.deleteTaskInstance({ ...first, state: 'failed' }), 'conflict');
    assert.equal(await store.deleteTaskInstance({ ...first, updatedAt: new Date(0) }), 'conflict');
    assert.equal(await store.deleteTaskInstance({ ...first, taskId: 'missing' }), 'not_found');
    await assert.rejects(store.patchTaskInstances([], [first]), /new state is required/i);
    await assert.rejects(store.patchTaskInstances([first], [], { note: 'x'.repeat(1001) }), /1000/);
    const unchanged = await store.patchTaskInstances([], [first], { newState: 'success' });
    assert.equal(unchanged.state, 'conflict');
    assert.equal((await store.patchTaskInstances([first], [first], { newState: 'success', note: 'Reviewed' })).state, 'conflict');
    assert.equal((await store.patchTaskInstances([first], [], { note: 'Reviewed' })).state, 'updated');
    assert.equal(await store.deleteTaskInstance(first), 'conflict');
    const current = await store.getTaskInstance(dag.dagId, 'run', 'first');
    assert.equal(current.note, 'Reviewed');
    assert.equal(await store.deleteTaskInstance({ ...current, updatedAt: null }), 'deleted');
    assert.equal(await store.getTaskInstance(dag.dagId, 'run', 'first'), null);
    assert.equal(await store.getXCom(dag.dagId, 'run', 'first', 'return_value', -1), undefined);
    assert.deepEqual(await store.getTaskInstance(dag.dagId, 'run', 'second'), second);
    assert.equal(await store.deleteTaskInstance(current), 'not_found');
  } finally { await store.close(); }
});

test('a bulk state update leaves already matching tasks unchanged', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const dag = new DAG({ dagId: 'mixed_update', tasks: [task('first', () => 1), task('second', () => 2)] });
  const instance = (id) => store.getTaskInstance(dag.dagId, 'run', id);
  try {
    await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    assert.equal((await store.patchTaskInstances([], [await instance('second')], { newState: 'failed' })).state, 'updated');
    const first = await instance('first');
    const second = await instance('second');
    const result = await store.patchTaskInstances([], [first, second], { newState: 'success' });
    assert.equal(result.state, 'updated');
    assert.deepEqual(result.taskInstances.map((item) => item.taskId), ['second']);
    assert.deepEqual(await instance('first'), first);
    assert.equal((await instance('second')).state, 'success');
  } finally { await store.close(); }
});
