import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { promisify } from 'node:util';
import test from 'node:test';
import { getConfiguredDagBundles } from '../dist/dag-bundle-config.js';
import { ExecutorConfiguration } from '../dist/executor/executor-configuration.js';
import { inlineTaskRunner } from '../dist/executor/task-runner.js';
import {
  AirflowApiServer, createPostgresMetadataStore, createSqliteMetadataStore, DAG, LocalExecutor,
  task, TeamOwnershipConflictError,
} from '../dist/index.js';

const executeFile = promisify(execFile);
const teamSetting = 'AIRFLOW__CORE__MULTI_TEAM';
const bundleSetting = 'AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST';
const executorSetting = 'AIRFLOW__CORE__EXECUTOR';

async function withEnvironment(settings, callback) {
  const previous = Object.fromEntries(Object.keys(settings).map((key) => [key, process.env[key]]));
  try {
    for (const [key, value] of Object.entries(settings)) {
      if (value === undefined) delete process.env[key];
      else process.env[key] = value;
    }
    return await callback();
  } finally {
    for (const [key, value] of Object.entries(previous)) {
      if (value === undefined) delete process.env[key];
      else process.env[key] = value;
    }
  }
}

test('bundle and executor settings validate names and resolve team scope', async () => {
  await withEnvironment({ [bundleSetting]: JSON.stringify([
    { name: 'analytics-dags', kwargs: { path: './dags' }, team_name: 'analytics' },
    { name: 'shared-dags' },
  ]) }, () => {
    const bundles = getConfiguredDagBundles();
    assert.equal(bundles[0].path, join(process.cwd(), 'dags'));
    assert.equal(bundles[0].teamName, 'analytics');
    assert.equal(bundles[1].teamName, undefined);
    for (const entries of [
      [{ name: 'same' }, { name: 'same' }],
      [{ name: 'bad', team_name: 'Invalid' }],
      [{ name: 'bad', kwargs: { path: '' } }],
      [{ name: 'bad', classpath: 'unsupported.Bundle' }],
    ]) {
      process.env[bundleSetting] = JSON.stringify(entries);
      assert.throws(getConfiguredDagBundles, TypeError);
    }
  });
  const executors = new ExecutorConfiguration('LocalExecutor;analytics=warehouse:RemoteExecutor,backup:OtherExecutor',
    'LocalExecutor', true);
  assert.equal(executors.resolve('analytics'), 'analytics::warehouse');
  assert.equal(executors.resolve('analytics', 'OtherExecutor'), 'analytics::backup');
  assert.equal(executors.resolve('analytics', 'LocalExecutor'), 'LocalExecutor');
  assert.equal(executors.resolve('finance'), 'LocalExecutor');
  assert.throws(() => executors.resolve('finance', 'warehouse'), TypeError);
  assert.throws(() => new ExecutorConfiguration('LocalExecutor;analytics=RemoteExecutor'), TypeError);
  assert.throws(() => new ExecutorConfiguration('LocalExecutor;analytics=RemoteExecutor;analytics=OtherExecutor',
    'LocalExecutor', true), TypeError);
});

test('team synchronization and bundle refresh preserve existing ownership', async () => {
  await withEnvironment({ [teamSetting]: 'true' }, async () => {
    const store = createSqliteMetadataStore(':memory:');
    const bundle = { bundleName: 'owned', bundleVersion: 'a'.repeat(64), archive: 'first' };
    try {
      await store.tryCreatePool({ poolName: 'default_pool_occupied', slots: 1,
        description: null, includeDeferred: false });
      await assert.rejects(store.syncTeams(['occupied']), TeamOwnershipConflictError);
      assert.deepEqual(await store.listTeams(), []);
      assert.equal((await store.getPool('default_pool_occupied')).teamName, null);

      await store.syncTeams(['first', 'second']);
      await store.saveDagBundleSnapshot(bundle);
      await store.saveDagBundleSnapshot({ ...bundle, teamName: 'first' });
      assert.equal((await store.getDagBundle(bundle.bundleName)).teamName, 'first');
      await assert.rejects(store.saveDagBundleSnapshot({
        ...bundle, bundleVersion: 'b'.repeat(64), archive: 'second', teamName: 'second',
      }), TeamOwnershipConflictError);
      assert.equal((await store.getLatestDagBundleSnapshot(bundle.bundleName)).bundleVersion, bundle.bundleVersion);
      assert.equal((await store.getDagBundle(bundle.bundleName)).teamName, 'first');
    } finally { await store.close(); }
  });
});

for (const dialect of ['sqlite', 'postgres']) {
  test(`${dialect} syncs teams and protects bundle ownership`, {
    skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL,
  }, async () => withEnvironment({ [teamSetting]: 'true', [executorSetting]: undefined }, async () => {
    const store = dialect === 'sqlite' ? createSqliteMetadataStore(':memory:')
      : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
    const suffix = randomUUID().slice(0, 12);
    const teams = ['data_' + suffix, 'ops_' + suffix];
    const bundleName = 'bundle_' + suffix;
    const dagId = 'dag_' + suffix;
    const version = 'a'.repeat(64);
    const dag = new DAG({ dagId, teamName: teams[1], isPausedUponCreation: false, tasks: [task('work', () => 1)] });
    const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
    try {
      assert.deepEqual(await store.syncTeams([teams[0], teams[1], teams[0]]), teams.map((name) => ({
        name, teamCreated: true, poolCreated: true,
      })));
      assert.deepEqual(await store.syncTeams(teams), teams.map((name) => ({ name, teamCreated: false, poolCreated: false })));
      for (const team of teams) assert.equal(await store.getResourceTeamName('pool', 'default_pool_' + team), team);
      const source = { root: '/virtual/' + bundleName, file: '/virtual/' + bundleName + '/dag.ts',
        bundleName, bundleVersion: version };
      await store.saveDagDefinition(dag.toDefinition(), new Date(), source,
        { bundleName, bundleVersion: version, archive: 'archive', teamName: teams[0] });
      assert.equal(await store.getDagTeamName(dagId), teams[0]);
      assert.equal(await store.getDefaultTaskPoolForDag(dagId), 'default_pool_' + teams[0]);
      await assert.rejects(store.deleteTeam(teams[0]), TeamOwnershipConflictError);
      assert.equal(await store.setDagBundleTeam(bundleName, teams[1]), true);
      assert.equal(await store.getDagTeamName(dagId), teams[1]);
      const response = await api.app.inject({ method: 'POST', url: `/api/v2/dags/${dagId}/dagRuns`,
        headers: { authorization: 'Bearer test' }, payload: { dag_run_id: 'queued', logical_date: null, conf: {} } });
      assert.equal(response.statusCode, 200, response.body);
      const runs = async (filters) => (await store.listDagRunBatchRecords({ dagIds: [dagId], ...filters }))
        .items.map((record) => record.dagRun.runId);
      assert.deepEqual(await runs({ teams: [teams[0]] }), []);
      assert.deepEqual(await runs({ teams: [teams[1]] }), ['queued']);
      assert.deepEqual(await runs({ visibleTeams: [teams[0]] }), []);
      assert.deepEqual(await runs({ visibleTeams: [teams[1]] }), ['queued']);
      await assert.rejects(store.setDagBundleTeam(bundleName, teams[0]), TeamOwnershipConflictError);
      await store.deleteDagRun(dagId, 'queued');
      assert.equal(await store.setDagBundleTeam(bundleName, null), true);
      assert.equal(await store.getDagTeamName(dagId), null);
    } finally {
      await api.close();
      try {
        await store.deleteDagDefinition(dagId);
        await store.db.deleteFrom('dag_bundle_versions').where('bundle_name', '=', bundleName).execute();
        await store.db.deleteFrom('dag_bundles').where('name', '=', bundleName).execute();
        for (const team of teams) await store.deleteTeam(team);
      } finally { await store.close(); }
    }
  }));
}

test('team commands verify and repair configured default pools', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airflow-team-cli-'));
  const database = 'sqlite:' + join(directory, 'metadata.db');
  const cli = new URL('../dist/cli.js', import.meta.url).pathname;
  const env = { ...process.env, [teamSetting]: 'true', [bundleSetting]: JSON.stringify([
    { name: 'analytics-dags', team_name: 'analytics' }, { name: 'shared-dags' },
  ]) };
  const run = (...args) => executeFile(process.execPath, [cli, 'teams', ...args, '--database', database], { env });
  try {
    await assert.rejects(run('verify'), (error) => error.code === 1 && error.stderr.includes('analytics'));
    assert.match((await run('sync')).stdout, /analytics.*created/);
    assert.match((await run('verify')).stdout, /valid/);
    assert.match((await run('sync')).stdout, /analytics.*ready/);
    const store = createSqliteMetadataStore(join(directory, 'metadata.db'));
    try {
      await store.initialize();
      await store.db.deleteFrom('pools').where('pool_name', '=', 'default_pool_analytics').execute();
    } finally { await store.close(); }
    await assert.rejects(run('verify'), (error) => error.code === 1 && error.stderr.includes('default_pool_analytics'));
    assert.match((await run('sync')).stdout, /default pool created/);
    assert.match((await run('verify')).stdout, /valid/);
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});

test('team executors receive the selected name for tasks and callbacks', async () => {
  await withEnvironment({ [teamSetting]: 'true',
    [executorSetting]: 'LocalExecutor;analytics=warehouse:CustomExecutor' }, async () => {
    const store = createSqliteMetadataStore(':memory:');
    const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
    const calls = [];
    const runner = {
      supportsMultiTeam: true,
      async run(task, context, args, signal, name) {
        calls.push(['task', task.taskId, name]);
        return inlineTaskRunner.run(task, context, args, signal);
      },
      async runTaskCallbacks(task, type, context, signal, name) {
        calls.push([type, task.taskId, name]);
      },
    };
    try {
      await store.createTeam('analytics');
      const dag = new DAG({ dagId: 'routed', isPausedUponCreation: false, tasks: [
        task('default', () => 'team'),
        task('explicit', () => 'alias', { executor: 'warehouse', onSuccessCallback: () => {} }),
        task('global', () => 'global', { executor: 'LocalExecutor' }),
      ] });
      const bundle = { bundleName: 'analytics-dags', bundleVersion: 'a'.repeat(64) };
      await store.saveDagDefinition(dag.toDefinition(), new Date(),
        { root: '/virtual', file: '/virtual/dag.ts', ...bundle },
        { ...bundle, archive: 'archive', teamName: 'analytics' });
      const response = await api.app.inject({ method: 'POST', url: '/api/v2/dags/routed/dagRuns',
        headers: { authorization: 'Bearer test' }, payload: { dag_run_id: 'queued', logical_date: null, conf: {} } });
      assert.equal(response.statusCode, 200, response.body);
      assert.throws(() => new LocalExecutor({ metadataStore: store,
        taskRunners: { 'analytics::warehouse': { run: runner.run } } }), /multi-team/);
      const executor = new LocalExecutor({ metadataStore: store, taskRunners: { 'analytics::warehouse': runner } });
      const result = await executor.runPersisted(dag, await store.getDagRunRecord('routed', 'queued'));
      assert.equal(result.dagRun.state, 'success');
      assert.deepEqual(calls.sort(), [
        ['success', 'explicit', 'analytics::warehouse'],
        ['task', 'default', 'analytics::warehouse'],
        ['task', 'explicit', 'analytics::warehouse'],
      ].sort());
    } finally {
      await api.close();
      await store.close();
    }
  });
});

test('team DAGs require a runner that supports multi-team execution', async () => {
  await withEnvironment({ [teamSetting]: 'true', [executorSetting]: undefined }, async () => {
    const dag = new DAG({ dagId: 'team_runner', teamName: 'analytics', tasks: [task('work', () => 1)] });
    const executor = new LocalExecutor({ taskRunner: { async run() { assert.fail('unexpected execution'); } } });
    const message = 'Executor "LocalExecutor" must support multi-team execution.';
    assert.deepEqual(executor.getSerializedDagRuntimeLimitations(dag), [message]);
    await assert.rejects(executor.run(dag), { message });
  });
});
