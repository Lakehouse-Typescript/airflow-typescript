import assert from 'node:assert/strict';
import test from 'node:test';
import { DAG, Label, mappedTaskGroup, task, taskGroup } from '../dist/index.js';
import { buildDagVersionDiff } from '../dist/dag-version-diff.js';

const version = (definition, bundleVersion = 'v1') => ({
  definition, bundleName: 'source', bundleVersion, relativeFileloc: 'dag.mjs',
});

test('DAG version diffs classify task dates, assets, dependencies and escaped paths', () => {
  const before = version({ tasks: [
    { taskId: 'a/b~c', inlets: ['a'], outlets: ['b'], startDate: '2026-01-01', endDate: '2026-02-01',
      taskIdPrefix: 'first', params: { 'a/b~c': 1 }, retries: 1 },
    { taskId: 'removed' },
  ], catchup: true, timezone: 'UTC', customSetting: 1 });
  const after = version({ tasks: [
    { taskId: 'added' },
    { taskId: 'a/b~c', inlets: ['c'], outlets: [], startDate: '2026-01-02', endDate: '2026-03-01',
      taskIdPrefix: 'second', params: { 'a/b~c': 2 }, retries: 2 },
  ], catchup: false, timezone: 'Europe/Berlin', newSetting: 2 }, 'v2');
  const diff = buildDagVersionDiff(before, after, 1, 2);
  const changes = Object.fromEntries(diff.changes.map((item) => [item.path, item]));
  const taskPath = '/dag/tasks/a~1b~0c/';
  for (const field of ['inlets', 'outlets']) assert.equal(changes[taskPath + field].category, 'asset');
  for (const field of ['startDate', 'endDate']) assert.equal(changes[taskPath + field].category, 'schedule');
  assert.equal(changes[taskPath + 'taskIdPrefix'].category, 'dependency');
  assert.equal(changes[taskPath + 'params/a~1b~0c'].category, 'param');
  assert.equal(changes[taskPath + 'retries'].impact, 'execution');
  assert.equal(changes['/dag/tasks/added'].before_digest, null);
  assert.equal(changes['/dag/tasks/removed'].after_digest, null);
  assert.equal(changes['/dag/customSetting'].operation, 'removed');
  assert.equal(changes['/dag/newSetting'].operation, 'added');
  assert.equal(changes['/dag/timezone'].category, 'schedule');
  assert.equal(changes['/provenance/bundle_version'].impact, 'provenance');
  assert.match(changes[taskPath + 'retries'].after_digest, /^sha256:[0-9a-f]{64}$/);
  assert.equal(buildDagVersionDiff(before, after, 1, 2, 2).changes.length, 2);
});

test('DAG version diffs ignore task order and retain malformed legacy task data', () => {
  const tasks = [{ taskId: 'a', retries: 1 }, { taskId: 'b', retries: 2 }];
  assert.equal(buildDagVersionDiff(version({ tasks }), version({ tasks: [...tasks].reverse() }), 1, 1).total_changes, 0);
  for (const malformed of [[{ taskId: 'a' }, { taskId: 'a' }], [{ retries: 1 }], null]) {
    const diff = buildDagVersionDiff(version({ tasks: malformed }), version({ tasks }), 1, 2);
    assert.equal(diff.changes.length, 1);
    assert.equal(diff.changes[0].path, '/dag/tasks');
    assert.equal(diff.changes[0].operation, 'changed');
  }
  for (const limit of [0, 5001, 1.5, NaN]) {
    assert.throws(() => buildDagVersionDiff(version({}), version({}), 1, 2, limit), RangeError);
  }
});

test('DAG version differences classify changes to labeled edges as dependencies', () => {
  const definition = (label) => {
    const first = task('first', () => 1);
    const second = task('second', () => 2);
    second.after(Label.of(label).on(first));
    return new DAG({ dagId: 'labels', tasks: [first, second] }).toDefinition();
  };
  const version = (definition) => ({ definition, bundleName: null, bundleVersion: null, relativeFileloc: null });
  const diff = buildDagVersionDiff(version(definition('ready')), version(definition('done')), 1, 2);
  const change = diff.changes.find((item) => item.path === '/dag/edgeInfo/first/second/label');
  assert.equal(change.category, 'dependency');
  assert.equal(change.impact, 'execution');
  assert.equal(change.before_value, 'ready');
  assert.equal(change.after_value, 'done');
});

test('DAG version differences classify task group membership as a dependency', () => {
  const before = new DAG({ dagId: 'group_diff', tasks: [taskGroup('group', () => task('first', () => 1))] }).toDefinition();
  const after = { ...before, taskGroups: before.taskGroups.map((group) => ({ ...group, taskIds: [...group.taskIds, 'new'] })) };
  const version = (definition) => ({ definition, bundleName: null, bundleVersion: null, relativeFileloc: null });
  const diff = buildDagVersionDiff(version(before), version(after), 1, 2);
  const change = diff.changes.find((item) => item.path === '/dag/taskGroups/group/taskIds');
  assert.equal(change?.category, 'dependency');
  assert.equal(change?.impact, 'execution');
  assert.deepEqual(change?.after_value, ['group.first', 'new']);
});

test('DAG version differences keep group identities stable across reordering and changes', () => {
  const dag = new DAG({ dagId: 'group_order', tasks: [
    taskGroup('first', () => task('work', () => 1)),
    taskGroup('second', () => task('work', () => 2)),
  ] }).toDefinition();
  const version = (definition) => ({ definition, bundleName: null, bundleVersion: null, relativeFileloc: null });
  const reordered = { ...dag, taskGroups: [...dag.taskGroups].reverse() };
  assert.equal(buildDagVersionDiff(version(dag), version(reordered), 1, 2).total_changes, 0);
  const changed = { ...dag, taskGroups: [
    { ...dag.taskGroups[0], childGroupIds: ['first.child'] },
    { groupId: 'third', taskIds: [] },
  ] };
  const changes = buildDagVersionDiff(version(dag), version(changed), 1, 2).changes;
  assert.deepEqual(changes.map(({ path, operation, category }) => [path, operation, category]), [
    ['/dag/taskGroups/first/childGroupIds', 'changed', 'dependency'],
    ['/dag/taskGroups/second', 'removed', 'dependency'],
    ['/dag/taskGroups/third', 'added', 'dependency'],
  ]);
  const duplicate = { ...dag, taskGroups: [dag.taskGroups[0], dag.taskGroups[0]] };
  assert.equal(buildDagVersionDiff(version(dag), version(duplicate), 1, 2).changes[0].path, '/dag/taskGroups');
});

test('DAG version differences classify group settings by their impact', () => {
  const dag = new DAG({ dagId: 'group_settings', tasks: [
    taskGroup('loop', () => task('work', () => 1)).loop({ maxIterations: 2 }),
    mappedTaskGroup('mapped', { value: [1, 2] }, () => task('work', () => 1)),
  ] }).toDefinition();
  const changed = { ...dag, taskGroups: dag.taskGroups.map((group) => group.groupId === 'loop' ? {
    ...group, tooltip: 'Details', uiColor: 'blue', uiFgColor: 'white', displayName: 'Loop',
    defaultArgs: { retries: 2, params: { limit: 3 }, inlets: ['asset'] },
    loop: { ...group.loop, maxIterations: 3, gateTaskId: 'new_gate', terminalTaskId: 'new_end' },
    futureSetting: true,
  } : { ...group, mappingInputs: [], mappingInputNames: ['other'] }) };
  const version = (definition) => ({ definition, bundleName: null, bundleVersion: null, relativeFileloc: null });
  const changes = Object.fromEntries(buildDagVersionDiff(version(dag), version(changed), 1, 2)
    .changes.map((change) => [change.path, [change.category, change.impact]]));
  for (const field of ['tooltip', 'uiColor', 'uiFgColor', 'displayName']) {
    assert.deepEqual(changes['/dag/taskGroups/loop/' + field], ['metadata', 'metadata']);
  }
  for (const field of ['gateTaskId', 'terminalTaskId']) {
    assert.deepEqual(changes['/dag/taskGroups/loop/loop/' + field], ['dependency', 'execution']);
  }
  for (const field of ['mappingInputs', 'mappingInputNames']) {
    assert.deepEqual(changes['/dag/taskGroups/mapped/' + field], ['dependency', 'execution']);
  }
  assert.deepEqual(changes['/dag/taskGroups/loop/loop/maxIterations'], ['task', 'execution']);
  assert.deepEqual(changes['/dag/taskGroups/loop/defaultArgs/retries'], ['task', 'execution']);
  assert.deepEqual(changes['/dag/taskGroups/loop/defaultArgs/params'], ['param', 'execution']);
  assert.deepEqual(changes['/dag/taskGroups/loop/defaultArgs/inlets'], ['asset', 'execution']);
  assert.deepEqual(changes['/dag/taskGroups/loop/futureSetting'], ['unknown', 'unknown']);
});
