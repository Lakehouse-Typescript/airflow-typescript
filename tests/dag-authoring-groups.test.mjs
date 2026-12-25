import assert from 'node:assert/strict';
import test from 'node:test';
import { createSqliteMetadataStore, DagBuilder, Label, LocalExecutor } from '../dist/index.js';

test('fluent groups expose their metadata and connect nested tasks', async () => {
  const builder = new DagBuilder('group_metadata');
  const start = builder.task('start', () => 1)();
  const group = builder.taskGroup('outer', {
    tooltip: 'Reports', uiColor: '#123456', uiFgColor: '#ffffff', displayName: 'Reports',
    defaultArgs: { owner: 'reports' },
  });
  const inner = group.taskGroup('inner');
  const first = inner.task('first', () => 2)();
  const last = inner.task('last', ({ value }) => value)({ value: first });
  const end = builder.task('end', () => 3)();
  group.after(start).before(end);
  inner.dependsOn(start);
  assert.equal(group.localGroupId, 'outer');
  assert.equal(group.parentGroupId, null);
  assert.equal(group.prefixGroupId, true);
  assert.equal(group.tooltip, 'Reports');
  assert.equal(group.uiColor, '#123456');
  assert.equal(group.uiFgColor, '#ffffff');
  assert.equal(group.displayName, 'Reports');
  assert.equal(group.defaultArgs.owner, 'reports');
  assert.equal(inner.parentGroupId, 'outer');
  assert.deepEqual(group.tasks.map((item) => item.taskId), [first.taskId, last.taskId]);
  assert.deepEqual(group.rootTasks.map((item) => item.taskId), [first.taskId]);
  assert.deepEqual(group.leafTasks.map((item) => item.taskId), [last.taskId]);
  group.assertAvailableForDag();
  const loop = builder.taskGroup('loop');
  loop.task('work', () => 1)();
  loop.loop({ maxIterations: 2 });
  const dag = builder.build();
  assert.ok(dag.tasks.some((item) => item.taskId === 'loop.__loop_gate'));
  const store = createSqliteMetadataStore(':memory:');
  try {
    const result = await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    assert.equal(result.dagRun.state, 'success');
    assert.equal(result.taskInstances.find((item) => item.taskId === last.taskId).result, 2);
  } finally { await store.close(); }
  assert.throws(() => group.taskGroup('later'), /already been built/);
});

test('fluent branches and task factories validate their inputs', () => {
  const builder = new DagBuilder('validation');
  assert.throws(() => builder.task('bad', null), /handler/);
  assert.throws(() => builder.if(null), /condition handler/);
  assert.throws(() => builder.switch(null), /task-reference handler/);
  assert.throws(() => builder.task(() => 1), /anonymous/i);
  const factory = builder.task('plain', () => 1);
  assert.throws(() => factory(1, 2), /one named input/);
  const plain = factory();
  const yes = builder.task('yes', () => 1)();
  const no = builder.task('no', () => 0)();
  const condition = builder.if(() => true, { taskId: 'condition' });
  assert.throws(() => condition.then(condition.task), /itself/);
  condition.then(yes);
  assert.throws(() => condition.then(no), /already has a true/);
  assert.throws(() => condition.else(yes), /same task for both branches/);
  condition.else(no);
  assert.throws(() => condition.else(plain), /already has a false/);
  const branch = builder.switch(() => plain, { taskId: 'switch' });
  branch.case(plain).before(yes).after(no);
  assert.throws(() => branch.case(plain), /more than once/);
  assert.doesNotThrow(() => builder.build());
});

test('labeled dependencies resolve fluent task groups', async () => {
  const builder = new DagBuilder('labeled_fluent_groups');
  const first = builder.taskGroup('first');
  first.task('work', () => 1)();
  const second = builder.taskGroup('second');
  second.task('work', () => 2)();
  const last = builder.task('last', () => 3)();
  second.after(Label.of('ready').on(first));
  last.after(Label.of('publish').on(second));
  const dag = builder.build();
  assert.deepEqual(dag.toDefinition().edgeInfo, {
    'first.downstream_join_id': { 'second.upstream_join_id': { label: 'ready' } },
    'second.downstream_join_id': { last: { label: 'publish' } },
  });
  const result = await new LocalExecutor().run(dag, { runId: 'run' });
  assert.equal(result.dagRun.state, 'success');
  assert.equal(result.taskInstances.find((item) => item.taskId === 'last').result, 3);
});
