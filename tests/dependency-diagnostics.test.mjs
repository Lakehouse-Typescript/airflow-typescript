import assert from 'node:assert/strict';
import test from 'node:test';
import { asset, createSqliteMetadataStore, DAG, Label, LocalExecutor, mappedTaskGroup, task, taskGroup } from '../dist/index.js';
import { getTaskInstanceDependencies } from '../dist/task-dependencies.js';
import { getDagDefinitionWarnings, isDagWarningType } from '../dist/dag-warnings.js';
import { getEdgeLabelsFrom, getEdgeLabelsTo, replaceLabeledNode, replaceUpstreamEdgeLabel } from '../dist/edge-labels.js';

test('task dependency diagnostics explain blocked scheduling', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const root = task('root', () => { throw new Error('failed'); });
  const child = task('child', () => 1, { maxActiveTisPerDag: 1 }).dependsOn(root);
  const dag = new DAG({ dagId: 'diagnostics', maxActiveTasks: 1, tasks: [root, child, task('other', () => 1)] });
  try {
    const executor = new LocalExecutor({ metadataStore: store });
    await executor.run(dag, { runId: 'first' });
    await executor.run(dag, { runId: 'second' });
    const first = await store.getTaskInstance('diagnostics', 'first', 'child', -1);
    const other = await store.getTaskInstance('diagnostics', 'first', 'other', -1);
    const second = await store.getTaskInstance('diagnostics', 'second', 'child', -1);
    await store.saveTaskInstance({ ...first, state: 'none', pool: 'missing' });
    await store.saveTaskInstance({ ...other, state: 'running' });
    await store.saveTaskInstance({ ...second, state: 'running' });
    const record = await store.getDagDefinitionRecord('diagnostics');
    const run = await store.getDagRunRecord('diagnostics', 'first');
    let candidate = await store.getTaskInstance('diagnostics', 'first', 'child', -1);
    let deps = await getTaskInstanceDependencies(store, record, run, candidate);
    assert.deepEqual(deps.map((item) => item.name), [
      'Dagrun Running', 'Pool Slots Available', 'Task Concurrency', 'Task Instance Slots Available', 'Trigger Rule',
    ]);
    assert.match(deps.find((item) => item.name === 'Trigger Rule').reason, /root=\[failed\]/);
    await store.saveTaskInstance({ ...candidate, pool: 'default_pool', poolSlots: 1000000 });
    candidate = await store.getTaskInstance('diagnostics', 'first', 'child', -1);
    deps = await getTaskInstanceDependencies(store, record, run, candidate);
    assert.match(deps.find((item) => item.name === 'Pool Slots Available').reason, /require 1000000/);
    assert.deepEqual(await getTaskInstanceDependencies(store, record, run, { ...candidate, state: 'success' }), []);
  } finally { await store.close(); }
});

test('mapped group diagnostics use only the matching upstream index', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const group = mappedTaskGroup('group', { value: ['good', 'bad'] }, ({ value }) => {
    const first = task('first', (_, args) => {
      if (args.value === 'bad') throw new Error('Failed input');
      return args.value;
    }).partial({ value });
    return task('second', () => 'done').dependsOn(first);
  });
  const dag = new DAG({ dagId: 'mapped_diagnostics', tasks: [group] });
  try {
    await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    const definition = await store.getDagDefinitionRecord(dag.dagId);
    const persisted = await store.getDagRunRecord(dag.dagId, 'run');
    const run = { ...persisted, dagRun: { ...persisted.dagRun, state: 'running' } };
    const instances = await store.listTaskInstances(dag.dagId, 'run');
    const second = instances.filter((item) => item.taskId === 'group.second');
    assert.deepEqual(second.map((item) => item.state), ['success', 'upstream_failed']);
    const dependencies = await Promise.all(second.map((item) =>
      getTaskInstanceDependencies(store, definition, run, { ...item, state: 'none' })));
    assert.equal(dependencies[0].find((item) => item.name === 'Trigger Rule'), undefined);
    assert.match(dependencies[1].find((item) => item.name === 'Trigger Rule').reason, /group\.first=\[failed\]/);
  } finally { await store.close(); }
});

test('diagnostics include indirect setup and additional teardown setup states', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const setup = task('setup', () => 'ready').asSetup();
  const otherSetup = task('other_setup', () => 'ready').asSetup();
  const work = task('work', () => 'done').dependsOn(setup);
  const end = task('end', () => 'done').dependsOn(work);
  const cleanup = task('cleanup', () => 'done').dependsOn(end, otherSetup).asTeardown({ setups: setup });
  const dag = new DAG({ dagId: 'setup_diagnostics', tasks: [setup, otherSetup, work, end, cleanup] });
  try {
    await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    const definition = await store.getDagDefinitionRecord(dag.dagId);
    const persisted = await store.getDagRunRecord(dag.dagId, 'run');
    const run = { ...persisted, dagRun: { ...persisted.dagRun, state: 'running' } };
    const instances = await store.listTaskInstances(dag.dagId, 'run');
    const reason = async (taskId) => (await getTaskInstanceDependencies(store, definition, run,
      { ...instances.find((item) => item.taskId === taskId), state: 'none' }))
      .find((item) => item.name === 'Trigger Rule')?.reason;
    await store.saveTaskInstance({ ...instances.find((item) => item.taskId === 'setup'), state: 'failed' });
    assert.match(await reason('end'), /setup task in scope is.*setup=\[failed\]/i);
    await store.saveTaskInstance({ ...instances.find((item) => item.taskId === 'other_setup'), state: 'failed' });
    assert.match(await reason('cleanup'), /all_done_setup_success.*other_setup=\[failed\]/i);
  } finally { await store.close(); }
});

test('labels follow task replacements and validate their inputs', () => {
  const a = task('a', () => 1), b = task('b', () => 2), c = task('c', () => 3), replacement = task('new', () => 4);
  a.before(Label.of('ready').on(b, b));
  c.after(Label.of('done').on(b));
  assert.deepEqual(getEdgeLabelsFrom(a).map(([node, label]) => [node.taskId, label]), [['b', 'ready']]);
  assert.deepEqual(getEdgeLabelsTo(c).map(([node, label]) => [node.taskId, label]), [['b', 'done']]);
  replaceLabeledNode(b, replacement);
  assert.deepEqual(getEdgeLabelsTo(c).map(([node, label]) => [node.taskId, label]), [['new', 'done']]);
  replaceUpstreamEdgeLabel(replacement, c, a);
  assert.equal(getEdgeLabelsTo(c)[0][0], a);
  assert.throws(() => Label.of(' '), /blank/);
  assert.throws(() => Label.of('x').on({}), /task or task group/);
});

test('DAG warnings report missing pools, ownership, assets and group cycles', () => {
  let leftStart, leftEnd, rightStart, rightEnd;
  const left = taskGroup('left', () => {
    leftStart = task('start', () => 1, { pool: 'missing' });
    leftEnd = task('end', () => 1, { pool: 'foreign' });
  });
  const right = taskGroup('right', () => {
    rightStart = task('start', () => 1);
    rightEnd = task('end', () => 1);
  });
  rightStart.dependsOn(leftStart);
  leftEnd.dependsOn(rightEnd);
  const first = new DAG({ dagId: 'first', tasks: [left, right],
    schedule: asset('test://one', { name: 'shared' }) }).toDefinition();
  const second = new DAG({ dagId: 'second', tasks: [task('work', () => 1)],
    schedule: asset('test://two', { name: 'shared' }) }).toDefinition();
  const warnings = getDagDefinitionWarnings([first, second], new Set(['default_pool', 'foreign']), {
    dagTeams: new Map([['first', 'finance']]), poolTeams: new Map([['foreign', 'other']]),
  });
  assert.ok(warnings.some((item) => item.warningType === 'non-existent pool'));
  assert.ok(warnings.some((item) => item.warningType === 'pool ownership'));
  assert.ok(warnings.some((item) => item.warningType === 'task group cycle'));
  assert.equal(warnings.filter((item) => item.warningType === 'asset conflict').length, 2);
  assert.equal(isDagWarningType('custom:warning'), true);
  assert.equal(isDagWarningType('Invalid'), false);
});
