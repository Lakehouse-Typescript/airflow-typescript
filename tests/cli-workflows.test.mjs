import assert from 'node:assert/strict';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { asset, createSqliteMetadataStore, DAG, LocalExecutor, task } from '../dist/index.js';
import { runAssetCli } from '../dist/asset-cli.js';
import { runCatalogCli } from '../dist/catalog-cli.js';
import { runDatabaseCli } from '../dist/database-cli.js';
import { runTaskCli } from '../dist/task-cli.js';

test('task and asset commands inspect, render, materialize, and clear persisted runs', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'airflow-cli-workflow-'));
  const path = join(directory, 'metadata.db');
  const database = 'sqlite:' + path;
  const store = createSqliteMetadataStore(path);
  const lines = [];
  t.mock.method(console, 'log', (...values) => lines.push(values.join(' ')));
  t.mock.method(console, 'error', (...values) => lines.push(values.join(' ')));
  const call = async (command, args, json = true) => {
    lines.length = 0;
    await command([...args, '--database', database, ...(json ? ['--output', 'json'] : [])]);
    return json ? JSON.parse(lines.at(-1)) : lines.join('\n');
  };
  const output = asset('test://cli-orders', { name: 'cli_orders', extra: { owner: 'finance' } });
  const first = task('first', () => 1, { templateFields: ['query'] }).partial({ query: 'SELECT {{ run_id }}' });
  const second = task('second', () => 2, { outlets: [output] }).dependsOn(first);
  const dag = new DAG({ dagId: 'cli_orders', tasks: [first, second] });
  try {
    await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'original' });
    assert.deepEqual((await call(runTaskCli, ['list', 'cli_orders'])).map((row) => row.task_id), ['first', 'second']);
    assert.equal(await call(runTaskCli, ['state', 'cli_orders', 'first', 'original'], false), 'success');
    assert.deepEqual((await call(runTaskCli, ['render', 'cli_orders', 'first', 'original']))[0], { query: 'SELECT original' });
    assert.equal((await call(runTaskCli, ['render', 'cli_orders', 'first', '2026-01-01T00:00:00Z']))[0].query,
      'SELECT 2026-01-01T00:00:00Z');
    assert.match(await call(runTaskCli, ['failed-deps', 'cli_orders', 'second', 'original'], false), /state success/);
    assert.equal((await call(runTaskCli, ['states-for-dag-run', 'cli_orders', 'original'])).length, 2);
    const listed = await call(runAssetCli, ['list', '--name-prefix-pattern', 'cli_', '--columns', 'id,name,uri']);
    assert.equal(listed.length, 1);
    const id = String(listed[0].id);
    assert.equal((await call(runAssetCli, ['get', id]))[0].references[0].dag_id, 'cli_orders');
    assert.equal((await call(runAssetCli, ['details', '--name', output.uri]))[0].uri, output.uri);
    const confFile = join(directory, 'conf.json');
    await writeFile(confFile, JSON.stringify({ source: 'cli' }));
    const materialized = await call(runAssetCli, ['materialize', '--uri', output.uri, '--dag-run-id', 'materialized',
      '--conf-file', confFile, '--note', 'requested', '--drain-dag', '--yes']);
    assert.equal(materialized[0].dag_run_id, 'materialized');
    assert.deepEqual((await store.getDagRunRecord('cli_orders', 'materialized')).conf, { source: 'cli' });
    const preview = await call(runTaskCli, ['clear', 'cli_orders', '--task-regex', 'first', '--downstream', '--dry-run']);
    assert.ok(preview.some((row) => row.task_id === 'second'));
    const cleared = await call(runTaskCli, ['clear', 'cli_orders', '--task-regex', 'first', '--downstream', '--yes']);
    assert.ok(cleared.some((row) => row.action === 'cleared'));
    assert.equal((await call(runTaskCli, ['state', 'cli_orders', 'first', 'original']))[0].state, 'none');
  } finally {
    await store.close();
    await rm(directory, { recursive: true, force: true });
  }
});

test('CLI options report invalid selections and database inspection failures', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'airflow-cli-options-'));
  const database = 'sqlite:' + join(directory, 'metadata.db');
  const previousExitCode = process.exitCode;
  t.mock.method(console, 'log', () => {});
  t.mock.method(console, 'error', () => {});
  try {
    await runDatabaseCli(['--help']);
    await runAssetCli(['materialize', '--help']);
    await runTaskCli(['state', '--help']);
    await runCatalogCli('config', ['get-value', '--help']);
    await assert.rejects(runTaskCli(['state', 'a', 'b', 'run', '--map-index', 'oops', '--database', database]), /not found/);
    await assert.rejects(runTaskCli(['list', 'a', '--output', 'invalid']), /--output/);
    await assert.rejects(runTaskCli(['list', 'a', '--bundle-name']), /requires a value/);
    await assert.rejects(runTaskCli(['list', 'a', '--verbose=yes']), /does not take a value/);
    await assert.rejects(runTaskCli(['list', 'a', '--unknown']), /Unknown or repeated/);
    await assert.rejects(runAssetCli(['details', '0', '--database', database]), /positive safe integer/);
    await assert.rejects(runAssetCli(['details', '--name', 'x', '--uri', 'test://x', '--database', database]), /Choose one/);
    await assert.rejects(runAssetCli(['materialize', '--name', 'x', '--conf', '{}', '--conf-file', 'a.json']), /Choose --conf/);
    await assert.rejects(runAssetCli(['details', '--uri', 'test://missing', '--database', database]), /not found/);
    await assert.rejects(runDatabaseCli(['check', '--database', 'invalid:']), /Database URL/);
    await assert.rejects(runDatabaseCli(['check', '--database', 'sqlite:' + join(directory, 'missing', 'db'), '--retry', '1', '--retry-delay', '0']), /Could not check/);
    await assert.rejects(runDatabaseCli(['check-migrations', '--database', 'sqlite:' + join(directory, 'missing', 'db'), '--migration-wait-timeout', '0']), /Could not inspect/);
    await assert.rejects(runDatabaseCli(['check', '--database', database, '--retry-delay', '-1']), /non-negative/);
    await assert.rejects(runCatalogCli('config', ['list', '--include-secrets']), /requires --show-values/);
    await assert.rejects(runCatalogCli('config', ['get-value', 'core', 'fernet_key']), /include-secrets/);
    await assert.rejects(runCatalogCli('config', ['get-value', 'missing', 'option']), /section/);
    await assert.rejects(runCatalogCli('config', ['get-value', 'core', 'missing']), /option/);
  } finally {
    process.exitCode = previousExitCode;
    await rm(directory, { recursive: true, force: true });
  }
});
