import assert from 'node:assert/strict';
import test from 'node:test';
import { createSqliteMetadataStore, DAG, LocalExecutor, task } from '../dist/index.js';
import { createTaskInstanceClearTarget } from '../dist/task-clear-selection.js';

test('task mutations validate selections and clear only failed descendants', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const previous = process.env.AIRFLOW__STATE_STORE__CLEAR_ON_SUCCESS;
  const first = task('first', () => 1);
  const second = task('second', () => 2).dependsOn(first);
  const third = task('third', () => 3).dependsOn(second);
  const dag = new DAG({ dagId: 'mutation', tasks: [first, second, third] });
  const instance = (id) => store.getTaskInstance('mutation', 'run', id, -1);
  const target = (item) => createTaskInstanceClearTarget(item, dag.toDefinition());
  try {
    await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    const a = await instance('first');
    const b = await instance('second');
    const c = await instance('third');
    const clearTarget = target(a);
    for (const invalid of [{ dagId: '' }, { runId: '' }, { taskId: '' }, { mapIndex: -2 }, { maxTries: 0 },
      { expectedTryNumber: -1 }, { runOnLatestVersion: 'yes' }, { loopGroupId: '' }, { loopTaskIds: [''] }]) {
      await assert.rejects(store.clearTaskInstances([{ ...clearTarget, ...invalid }]));
    }
    await assert.rejects(store.clearTaskInstances([clearTarget], { clearedAt: new Date(NaN) }), TypeError);
    await assert.rejects(store.clearTaskInstances([clearTarget], { note: 'x'.repeat(1001) }), RangeError);
    await assert.rejects(store.clearTaskInstances([clearTarget], { runOnLatestVersion: 1 }), TypeError);
    assert.equal((await store.clearTaskInstances([{ ...clearTarget, dagId: 'missing' }])).state, 'not_found');
    assert.equal((await store.clearTaskInstances([{ ...clearTarget, runId: 'missing' }])).state, 'not_found');
    assert.equal((await store.clearTaskInstances([{ ...clearTarget, taskId: 'missing' }])).state, 'conflict');
    assert.equal((await store.clearTaskInstances([{ ...clearTarget, expectedState: 'failed' }])).state, 'conflict');
    await assert.rejects(store.patchTaskInstances([], [a], { newState: 'running' }), TypeError);
    await assert.rejects(store.patchTaskInstances([], [a], { newState: 'failed', updatedAt: new Date(NaN) }), TypeError);
    await assert.rejects(store.patchTaskInstances([], [], { failedDownstreamTargets: [target(b)] }), TypeError);
    for (const invalid of [{ mapIndex: -2 }, { maxTries: 0 }, { expectedTryNumber: 0 }]) {
      await assert.rejects(store.patchTaskInstances([], [a], { newState: 'failed',
        failedDownstreamTargets: [{ ...target(b), ...invalid }] }));
    }
    process.env.AIRFLOW__STATE_STORE__CLEAR_ON_SUCCESS = 'true';
    assert.equal((await store.patchTaskInstances([], [b], { newState: 'failed' })).state, 'updated');
    await store.setTaskStateStoreEntry('mutation', 'run', 'second', -1, 'cursor', 42, null);
    assert.equal((await store.patchTaskInstances([], [await instance('second')], { newState: 'success' })).state, 'updated');
    assert.equal(await store.getTaskStateStoreEntry('mutation', 'run', 'second', -1, 'cursor'), null);
    await store.patchTaskInstances([], [await instance('second')], { newState: 'failed' });
    const failed = await instance('second');
    assert.equal((await store.patchTaskInstances([], [a], { newState: 'skipped',
      failedDownstreamTargets: [{ ...target(failed), expectedTryNumber: 99 }] })).state, 'conflict');
    assert.equal((await store.patchTaskInstances([], [a], { newState: 'skipped',
      failedDownstreamTargets: [target(failed), target(c)] })).state, 'updated');
    assert.equal((await instance('second')).state, 'none');
    assert.equal((await instance('third')).state, 'success');
    assert.equal((await store.getDagRun('mutation', 'run')).state, 'queued');
  } finally {
    if (previous === undefined) delete process.env.AIRFLOW__STATE_STORE__CLEAR_ON_SUCCESS;
    else process.env.AIRFLOW__STATE_STORE__CLEAR_ON_SUCCESS = previous;
    await store.close();
  }
});
