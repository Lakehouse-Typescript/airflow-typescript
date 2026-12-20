import assert from 'node:assert/strict';
import test from 'node:test';
import { chain, chainLinear, crossDownstream, createSqliteMetadataStore, DAG, LocalExecutor, task } from '../dist/index.js';
import { getSetupTeardownTaskIdsForRoots, selectTaskInstancesForClear } from '../dist/task-clear-selection.js';

test('dependency chains connect single nodes and fan out across layers', () => {
  const [a, b, c, d, e] = ['a', 'b', 'c', 'd', 'e'].map((id) => task(id, () => id));
  chain([a, b], c, [d, e]);
  assert.deepEqual(c.upstreamTasks.map((item) => item.taskId).sort(), ['a', 'b']);
  for (const child of [d, e]) assert.deepEqual(child.upstreamTasks.map((item) => item.taskId), ['c']);
  crossDownstream([a, b], [d, e]);
  for (const child of [d, e]) assert.deepEqual(child.upstreamTasks.map((item) => item.taskId).sort(), ['a', 'b', 'c']);
  const [f, g] = ['f', 'g'].map((id) => task(id, () => id));
  chainLinear([a, b], [f, g]);
  assert.deepEqual(f.upstreamTasks.map((item) => item.taskId).sort(), ['a', 'b']);
  assert.deepEqual(g.upstreamTasks.map((item) => item.taskId).sort(), ['a', 'b']);
});

test('clearing older definitions follows setup and teardown edges in both directions', async () => {
  const store = createSqliteMetadataStore(':memory:');
  try {
    const setup = task('setup', () => 1).asSetup();
    const work = task('work', () => { throw new Error('Work failed'); }).dependsOn(setup);
    const cleanup = task('cleanup', () => 1).dependsOn(work).asTeardown({ setups: setup });
    const dag = new DAG({ dagId: 'legacy_clear', tasks: [setup, work, cleanup] });
    await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    const original = dag.toDefinition();
    const definition = { ...original, tasks: original.tasks.map((item) => {
      const { upstreamSetupTaskIds, teardownSetupTaskIds, ...legacy } = item;
      return legacy;
    }) };
    assert.deepEqual([...getSetupTeardownTaskIdsForRoots(definition, ['missing', 'cleanup'])].sort(), ['setup']);
    assert.deepEqual([...getSetupTeardownTaskIdsForRoots(definition, ['work'])].sort(), ['cleanup', 'setup']);
    const instances = await store.listTaskInstances(dag.dagId, 'run');
    const selected = selectTaskInstancesForClear(definition, instances, {
      taskIds: new Set(['work']), mapIndexes: new Map([['work', new Set([-1])]]),
      onlyFailed: true, onlyRunning: false, includeUpstream: true, includeDownstream: true,
    });
    assert.deepEqual(selected.map((item) => item.taskId).sort(), ['cleanup', 'setup', 'work']);
  } finally { await store.close(); }
});

test('clear selections tolerate removed tasks and stale setup references', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const setup = task('setup', () => 1).asSetup();
  const work = task('work', () => { throw new Error('Work failed'); }).dependsOn(setup);
  const cleanup = task('cleanup', () => 1).dependsOn(work).asTeardown({ setups: setup });
  const dag = new DAG({ dagId: 'clear_legacy', tasks: [setup, work, cleanup] });
  try {
    await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    const instances = await store.listTaskInstances(dag.dagId, 'run');
    const definition = dag.toDefinition();
    const select = (definition, id) => selectTaskInstancesForClear(definition, instances, {
      taskIds: new Set([id]), mapIndexes: new Map(), onlyFailed: false, onlyRunning: false,
      includeUpstream: false, includeDownstream: false,
    }).map(item => item.taskId).sort();
    assert.deepEqual(select(definition, 'setup'), ['cleanup', 'setup']);
    const removed = { ...definition, tasks: definition.tasks.filter(item => item.taskId !== 'work') };
    assert.deepEqual(select(removed, 'work'), ['work']);
    const stale = { ...definition, tasks: definition.tasks.map(item => item.taskId === 'work'
      ? { ...item, upstreamSetupTaskIds: ['removed_setup'] } : item) };
    assert.deepEqual(select(stale, 'work'), ['work']);
  } finally { await store.close(); }
});
