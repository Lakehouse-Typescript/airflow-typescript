import assert from 'node:assert/strict';
import test from 'node:test';
import { createSqliteMetadataStore, DAG, LocalExecutor, task, taskGroup } from '../dist/index.js';
import { getTaskInstanceDependencies } from '../dist/task-dependencies.js';

test('loop dependency diagnostics distinguish unfinished, failed, and completed regions', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const loop = taskGroup('loop', () => task('work', ({ loop }) => loop.index))
    .loop({ maxIterations: 3, until: ({ index }) => index === 2 });
  const report = task('report', () => 'done').dependsOn(loop);
  const dag = new DAG({ dagId: 'loop_diagnostics', tasks: [loop, report] });
  const listInstances = store.listTaskInstances;
  const listXcoms = store.listXComRecords;
  const listTrajectories = store.listTaskLoopTrajectories;
  try {
    assert.equal((await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' })).dagRun.state, 'success');
    const definition = await store.getDagDefinitionRecord(dag.dagId);
    const persisted = await store.getDagRunRecord(dag.dagId, 'run');
    const run = { ...persisted, dagRun: { ...persisted.dagRun, state: 'running' } };
    const all = await listInstances.call(store, dag.dagId, 'run');
    const allXcoms = await listXcoms.call(store, dag.dagId, 'run');
    const gateId = definition.definition.taskGroups.find((group) => group.groupId === 'loop').loop.gateTaskId;
    const candidate = { ...all.find((item) => item.taskId === 'report'), state: 'none' };
    const first = all.filter((item) => item.regionIndex !== 2 && item.regionIndex !== 3);
    let instances = first;
    let xcoms = allXcoms.filter((item) => item.regionIndex !== 2 && item.regionIndex !== 3);
    store.listTaskInstances = async () => instances;
    store.listXComRecords = async () => xcoms;
    const reason = async () => (await getTaskInstanceDependencies(store, definition, run, candidate))
      .find((item) => item.name === 'Trigger Rule')?.reason;
    assert.match(await reason(), /none/);
    instances = first.map((item) => item.taskId === gateId ? { ...item, state: 'failed' } : item);
    assert.match(await reason(), /failed/);
    instances = first.map((item) => item.taskId === gateId ? { ...item, state: 'running' } : item);
    assert.match(await reason(), /none/);
    instances = first.map((item) => item.taskId === 'loop.work' ? { ...item, state: 'running' } : item);
    xcoms = xcoms.map((item) => item.taskId === gateId ? { ...item, value: { stop: true } } : item);
    assert.match(await reason(), /none/);
    instances = first;
    assert.equal(await reason(), undefined);
    xcoms = xcoms.filter((item) => item.taskId !== gateId);
    assert.equal(await reason(), undefined);
    instances = first.filter((item) => item.taskId !== gateId);
    assert.match(await reason(), /none/);
    instances = first.filter((item) => item.regionId == null);
    assert.match(await reason(), /none/);
    store.listTaskLoopTrajectories = async () => [];
    assert.match(await reason(), /none/);
    assert.deepEqual(await getTaskInstanceDependencies(store, definition, run, { ...candidate, state: 'success' }), []);
  } finally {
    store.listTaskInstances = listInstances;
    store.listXComRecords = listXcoms;
    store.listTaskLoopTrajectories = listTrajectories;
    await store.close();
  }
});

test('loop body diagnostics use the current region for upstream states', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const loop = taskGroup('loop', () => {
    const first = task('first', () => 'ready');
    return task('second', () => 'done').dependsOn(first);
  }).loop({ maxIterations: 2 });
  const dag = new DAG({ dagId: 'loop_body_diagnostics', tasks: [loop] });
  try {
    await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    const definition = await store.getDagDefinitionRecord(dag.dagId);
    const persisted = await store.getDagRunRecord(dag.dagId, 'run');
    const run = { ...persisted, dagRun: { ...persisted.dagRun, state: 'running' } };
    const instances = await store.listTaskInstances(dag.dagId, 'run');
    const second = instances.find((item) => item.taskId === 'loop.second' && item.regionIndex === 2);
    assert.ok(second);
    const reason = async () => (await getTaskInstanceDependencies(store, definition, run, { ...second, state: 'none' }))
      .find((item) => item.name === 'Trigger Rule')?.reason;
    const first = instances.find((item) => item.taskId === 'loop.first' && item.regionIndex === 1);
    const current = instances.find((item) => item.taskId === 'loop.first' && item.regionIndex === 2);
    await store.saveTaskInstance({ ...first, state: 'failed' });
    assert.equal(await reason(), undefined);
    await store.saveTaskInstance({ ...current, state: 'failed' });
    assert.match(await reason(), /loop\.first=\[failed\]/);
  } finally { await store.close(); }
});
