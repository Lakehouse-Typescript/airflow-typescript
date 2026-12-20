import assert from 'node:assert/strict';
import test from 'node:test';
import { createSqliteMetadataStore, DAG, LocalExecutor, mappedTaskGroup, task } from '../dist/index.js';
import { getTaskInstanceDependencies } from '../dist/task-dependencies.js';

test('dependency diagnostics respect mapped indices, per-run limits and pool teams', async () => {
  const previousTeamMode = process.env.AIRFLOW__CORE__MULTI_TEAM;
  process.env.AIRFLOW__CORE__MULTI_TEAM = 'true';
  const store = createSqliteMetadataStore(':memory:');
  try {
    const group = mappedTaskGroup('group', { value: [0, 1] }, () => {
      const first = task('first', () => 'ready');
      return task('second', () => 'done', { maxActiveTisPerDagRun: 1 }).dependsOn(first);
    });
    const dag = new DAG({ dagId: 'scoped_dependencies', tasks: [group] });
    await store.syncTeams(['finance', 'operations']);
    await store.tryCreatePool({ poolName: 'operations_pool', slots: 2, description: null,
      includeDeferred: false, teamName: 'operations' });
    const bundle = { bundleName: 'finance_bundle', bundleVersion: 'a'.repeat(64) };
    await store.saveDagDefinition(dag.toDefinition(), new Date(),
      { root: '/virtual', file: '/virtual/dag.ts', ...bundle },
      { ...bundle, archive: 'archive', teamName: 'finance' });
    assert.equal((await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' })).dagRun.state, 'success');
    const definition = await store.getDagDefinitionRecord(dag.dagId);
    const persisted = await store.getDagRunRecord(dag.dagId, 'run');
    const run = { ...persisted, dagRun: { ...persisted.dagRun, state: 'running' } };
    const first = await store.getTaskInstance(dag.dagId, 'run', 'group.first', 0);
    const second = await store.getTaskInstance(dag.dagId, 'run', 'group.second', 0);
    const other = await store.getTaskInstance(dag.dagId, 'run', 'group.second', 1);
    await store.saveTaskInstance({ ...first, state: 'failed' });
    await store.saveTaskInstance({ ...other, state: 'running' });
    await store.saveTaskInstance({ ...second, state: 'none', pool: 'operations_pool' });
    const inspect = async () => getTaskInstanceDependencies(store, definition, run,
      await store.getTaskInstance(dag.dagId, 'run', 'group.second', 0));
    let dependencies = await inspect();
    assert.deepEqual(dependencies.map(({ name }) => name), ['Pool Team', 'Task Concurrency', 'Trigger Rule']);
    assert.match(dependencies[0].reason, /operations/);
    assert.match(dependencies[1].reason, /per run/);
    assert.match(dependencies[2].reason, /group.first=\[failed\]/);
    await store.saveTaskInstance({ ...first, state: 'success' });
    await store.saveTaskInstance({ ...other, state: 'failed' });
    await store.saveTaskInstance({ ...second, state: 'none', pool: 'default_pool' });
    dependencies = await inspect();
    assert.deepEqual(dependencies, []);
  } finally {
    if (previousTeamMode === undefined) delete process.env.AIRFLOW__CORE__MULTI_TEAM;
    else process.env.AIRFLOW__CORE__MULTI_TEAM = previousTeamMode;
    await store.close();
  }
});

test('dependency diagnostics recover setup scope from older task definitions', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const attach = store.attachDagRunVersions;
  try {
    const setup = task('setup', () => 1).asSetup();
    const work = task('work', () => 2).dependsOn(setup);
    const dag = new DAG({ dagId: 'legacy_scope', tasks: [setup, work] });
    await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    const record = await store.getDagDefinitionRecord(dag.dagId);
    const run = await store.getDagRunRecord(dag.dagId, 'run');
    const legacy = { ...record, definition: { ...record.definition,
      tasks: record.definition.tasks.map(({ upstreamSetupTaskIds, teardownSetupTaskIds, ...rest }) => rest) } };
    store.attachDagRunVersions = async ([record]) => [{ ...record, dagVersions: [] }];
    const setupInstance = await store.getTaskInstance(dag.dagId, 'run', 'setup');
    const workInstance = await store.getTaskInstance(dag.dagId, 'run', 'work');
    await store.saveTaskInstance({ ...setupInstance, state: 'failed' });
    const dependencies = await getTaskInstanceDependencies(store, legacy,
      { ...run, dagRun: { ...run.dagRun, state: 'running' } }, { ...workInstance, state: 'none' });
    assert.match(dependencies.find(({ name }) => name === 'Trigger Rule').reason, /setup=\[failed\]/);
  } finally {
    store.attachDagRunVersions = attach;
    await store.close();
  }
});
