import assert from 'node:assert/strict';
import test from 'node:test';
import { createSqliteMetadataStore, DagBuilder, LocalExecutor } from '../dist/index.js';
import { buildDagVersionDiff } from '../dist/dag-version-diff.js';

test('fluent DAGs resolve nested task outputs, groups and conditional branches', async () => {
  for (const selected of [true, false]) {
    const store = createSqliteMetadataStore(':memory:');
    try {
      const builder = new DagBuilder('fluent_' + selected);
      const source = builder.task('source', () => ({ value: 3 }))();
      const group = builder.taskGroup('compute', { tooltip: 'Compute values' });
      const double = group.task('double', ({ values }) => values[0] * 2)({ values: [source.output] });
      const condition = builder.if(({ enabled }) => enabled, { enabled: selected }, { taskId: 'condition' });
      const yes = builder.task('yes', ({ value }) => value)({ value: double });
      const no = builder.task('no', () => -1)();
      condition.then(yes).else(no);
      const finish = builder.task('finish', ({ values }) => values, { triggerRule: 'all_done' })({ values: [yes, no] });
      const dag = builder.build();
      assert.equal(builder.build(), dag);
      assert.deepEqual(builder.taskIds, ['source', 'compute.double', 'condition', 'yes', 'no', 'finish']);
      assert.equal(group.groupId, 'compute');
      assert.equal(group.tooltip, 'Compute values');
      assert.equal(group.tasks.length, 1);
      assert.throws(() => builder.task('later', () => 0), /already been built/);
      const result = await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
      assert.equal(result.taskInstances.find((item) => item.taskId === 'condition').state, 'success');
      assert.equal(result.taskInstances.find((item) => item.taskId === 'yes').state, selected ? 'success' : 'skipped');
      assert.equal(result.taskInstances.find((item) => item.taskId === 'no').state, selected ? 'skipped' : 'success');
    } finally { await store.close(); }
  }
});

test('switches select declared tasks and reject foreign results', async () => {
  const store = createSqliteMetadataStore(':memory:');
  try {
    const builder = new DagBuilder('switching');
    const a = builder.task('a', () => 'A')();
    const b = builder.task('b', () => 'B')();
    const branch = builder.switch(() => b, { taskId: 'choose' });
    branch.case(a).case(b);
    assert.throws(() => branch.case(a), /more than once/);
    const result = await new LocalExecutor({ metadataStore: store }).run(builder.build(), { runId: 'run' });
    assert.equal(result.taskInstances.find((item) => item.taskId === 'a').state, 'skipped');
    assert.equal(result.taskInstances.find((item) => item.taskId === 'b').result, 'B');
    const other = new DagBuilder('other');
    const foreign = other.task('foreign', () => 1)();
    const invalid = new DagBuilder('invalid_switch');
    const target = invalid.task('target', () => 1)();
    invalid.switch(() => foreign, { taskId: 'choose' }).case(target);
    const failed = await new LocalExecutor({ metadataStore: store }).run(invalid.build(), { runId: 'run' });
    assert.equal(failed.dagRun.state, 'failed');
    assert.match(failed.taskInstances.find((item) => item.taskId === 'choose').error.message, /another DagBuilder/);
  } finally { await store.close(); }
});

test('fluent DAG validation catches incomplete factories, branches and circular inputs', () => {
  const builder = new DagBuilder('validation');
  const factory = builder.task('one', () => 1);
  assert.throws(() => builder.build(), /never called/);
  const one = factory();
  assert.throws(() => factory(), /only be called once/);
  assert.throws(() => builder.task('one', () => 2), /already declared/);
  assert.throws(() => builder.task('x', () => 1, { taskId: 'y' }), /must match/);
  assert.throws(() => builder.task('bad.id', () => 1), /only letters/);
  const cycle = {}; cycle.self = cycle;
  const input = builder.task('input', ({ value }) => value);
  assert.throws(() => input(cycle), /circular/);
  assert.throws(() => input(null), /must be an object/);
  input({ value: one.output });
  const condition = builder.if(() => true, { taskId: 'condition' });
  assert.throws(() => condition.else(one), /true branch before/);
  assert.throws(() => builder.build(), /no true branch/);
  condition.then(one);
  assert.throws(() => condition.else(one), /same task/);
  const foreign = new DagBuilder('foreign').task('other', () => 1)();
  assert.throws(() => condition.else(foreign), /must belong/);
  const branch = builder.switch(() => one, { taskId: 'switch' });
  assert.throws(() => builder.build(), /no cases/);
  assert.throws(() => branch.case(branch.task), /itself/);
  branch.case(one);
  builder.build();
});

test('DAG version differences classify changes and preserve task identities', () => {
  const version = (definition, bundleVersion = 'v1') => ({
    definition, bundleName: 'bundle', bundleVersion, relativeFileloc: 'dag.ts',
  });
  const before = version({
    description: 'old', schedule: 'daily', assets: ['a'], deadline: 1,
    tasks: [{ taskId: 'keep', retries: 1, upstreamTaskIds: ['a'], params: { x: 1 } }, { taskId: 'remove' }],
  });
  const after = version({
    description: 'new', schedule: 'hourly', assets: ['b'], deadline: 2,
    tasks: [{ taskId: 'add' }, { taskId: 'keep', retries: 2, upstreamTaskIds: [], params: { x: 2 } }],
  }, 'v2');
  const diff = buildDagVersionDiff(before, after, 1, 2);
  assert.equal(diff.truncated, false);
  const byPath = Object.fromEntries(diff.changes.map((change) => [change.path, change]));
  assert.equal(byPath['/dag/tasks/add'].operation, 'added');
  assert.equal(byPath['/dag/tasks/remove'].operation, 'removed');
  assert.equal(byPath['/dag/tasks/keep/upstreamTaskIds'].category, 'dependency');
  assert.equal(byPath['/dag/tasks/keep/params/x'].category, 'param');
  assert.equal(byPath['/dag/schedule'].category, 'schedule');
  assert.equal(byPath['/dag/assets'].category, 'asset');
  assert.equal(byPath['/provenance/bundle_version'].category, 'provenance');
  assert.match(byPath['/dag/description'].before_digest, /^sha256:/);
  assert.equal(buildDagVersionDiff(before, after, 1, 2, 1).truncated, true);
  assert.equal(buildDagVersionDiff(before, before, 1, 1).total_changes, 0);
  assert.throws(() => buildDagVersionDiff(before, after, 1, 2, 0), RangeError);
});
