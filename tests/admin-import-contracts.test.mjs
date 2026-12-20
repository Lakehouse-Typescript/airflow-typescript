import assert from 'node:assert/strict';
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { runAdminCli } from '../dist/admin-cli.js';
import { createSqliteMetadataStore } from '../dist/index.js';

test('administrative imports validate entries and preserve variable values', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'airflow-admin-import-'));
  const database = 'sqlite:' + join(directory, 'metadata.db');
  const store = createSqliteMetadataStore(join(directory, 'metadata.db'));
  const file = join(directory, 'input.json');
  const output = join(directory, 'output.json');
  const messages = [];
  t.mock.method(console, 'log', (...args) => messages.push(args.join(' ')));
  const run = (kind, ...args) => runAdminCli(kind, [...args, '--database', database]);
  try {
    for (const slots of ['-2', '1.5', '9007199254740992']) {
      await assert.rejects(run('pools', 'set', 'batch', slots, 'Batch'), /Pool slots/);
    }
    for (const data of [[], { batch: { slots: -2 } }, { batch: { slots: 1, include_deferred: 'yes' } }]) {
      await writeFile(file, JSON.stringify(data));
      await assert.rejects(run('pools', 'import', file), /Pool imports|pool entry/);
    }
    await writeFile(file, JSON.stringify({ batch: { slots: -1, description: 'Batch', include_deferred: true } }));
    await run('pools', 'import', file);
    assert.equal((await store.getPoolRecord('batch')).slots, -1);
    await writeFile(file, JSON.stringify({ config: { value: { value: 'nested' }, description: 'Settings' }, plain: 'text' }));
    await run('variables', 'import', file);
    await assert.rejects(run('variables', 'import', file, '--action-on-existing-key', 'fail'), /already exist/);
    await run('variables', 'import', file, '--action-on-existing-key', 'skip');
    assert.match(messages.at(-1), /Imported 0 of 2/);
    await run('variables', 'export', output, '--include-secrets');
    const exported = JSON.parse(await readFile(output, 'utf8'));
    assert.deepEqual(exported.config, { value: { value: 'nested' }, description: 'Settings' });
    assert.equal(exported.plain, 'text');
    await assert.rejects(run('variables', 'set', 'config', '{bad', '--json'), /not valid JSON/);
    await assert.rejects(run('variables', 'set', 'config', 'x', '--global', '--team-name', 'finance'), /Choose/);
    for (const data of [[], { config: { value: 'x', description: 1 } }, { config: { value: 'x', team_name: 1 } }]) {
      await writeFile(file, JSON.stringify(data));
      await assert.rejects(run('variables', 'import', file), /imports|descriptions|team names/);
    }
    assert.equal(JSON.parse((await store.getVariable('config')).value).value, 'nested');
    await run('variables', 'get', 'missing', '--default', '{"fallback":true}', '--json');
    assert.equal(messages.at(-1), '{"fallback":true}');
  } finally { await store.close(); await rm(directory, { recursive: true, force: true }); }
});

test('team verification reports missing configured teams and creates their default pools on sync', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'airflow-team-sync-'));
  const database = 'sqlite:' + join(directory, 'metadata.db');
  const keys = ['AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST', 'AIRFLOW__CORE__MULTI_TEAM'];
  const previous = keys.map((key) => process.env[key]);
  const exitCode = process.exitCode;
  const messages = [];
  t.mock.method(console, 'log', (...args) => messages.push(args.join(' ')));
  t.mock.method(console, 'error', (...args) => messages.push(args.join(' ')));
  const run = (command) => runAdminCli('teams', [command, '--database', database]);
  try {
    process.env[keys[0]] = JSON.stringify([{ name: 'finance', kwargs: { path: directory }, team_name: 'finance' }]);
    process.env[keys[1]] = 'false';
    await run('verify');
    assert.equal(process.exitCode, 1);
    assert.ok(messages.some((message) => /multi_team/.test(message)));
    assert.ok(messages.some((message) => /finance.*missing/.test(message)));
    process.exitCode = exitCode;
    process.env[keys[1]] = 'true';
    await run('sync');
    await run('verify');
    assert.match(messages.at(-1), /configuration is valid/);
    const store = createSqliteMetadataStore(join(directory, 'metadata.db'));
    try {
      await store.saveDagBundleSnapshot({ bundleName: 'finance-dags', bundleVersion: 'a'.repeat(64), archive: 'archive' });
    } finally { await store.close(); }
    const teamCommand = (...args) => runAdminCli('teams', [...args, '--database', database]);
    await assert.rejects(teamCommand('assign-bundle', 'missing', 'finance'), /DAG bundle "missing" was not found/);
    await assert.rejects(teamCommand('unassign-bundle', 'missing'), /DAG bundle "missing" was not found/);
    await teamCommand('assign-bundle', 'finance-dags', 'finance');
    await teamCommand('unassign-bundle', 'finance-dags');
  } finally {
    process.exitCode = exitCode;
    for (const [index, key] of keys.entries()) {
      if (previous[index] === undefined) delete process.env[key]; else process.env[key] = previous[index];
    }
    await rm(directory, { recursive: true, force: true });
  }
});

test('pool listing returns saved pool capacity and descriptions', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'airflow-pool-list-'));
  const database = 'sqlite:' + join(directory, 'metadata.db');
  const messages = [];
  t.mock.method(console, 'log', (message) => messages.push(message));
  const run = (...args) => runAdminCli('pools', [...args, '--database', database]);
  try {
    await run('set', 'batch', '3', 'Batch processing', '--include-deferred');
    await run('set', 'interactive', '2', 'Interactive work');
    await run('list', '--output', 'json');
    const pools = JSON.parse(messages.at(-1));
    assert.deepEqual(pools.filter((pool) => pool.pool === 'batch' || pool.pool === 'interactive')
      .map(({ pool, slots, description, include_deferred }) => [pool, slots, description, include_deferred]).sort(),
      [['batch', 3, 'Batch processing', true], ['interactive', 2, 'Interactive work', false]]);
  } finally { await rm(directory, { recursive: true, force: true }); }
});
