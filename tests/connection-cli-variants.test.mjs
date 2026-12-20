import assert from 'node:assert/strict';
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import pg from 'pg';
import { createSqliteMetadataStore } from '../dist/index.js';
import { runConnectionCli } from '../dist/connection-cli.js';
import { collectAirflowProviderMetadata, collectProviderDefaultConnections } from '../dist/connection-provider.js';
import { createConnectionTestProviderMap, testConnection } from '../dist/connection-testing.js';

test('PostgreSQL connection checks ignore structured and null URL options', async (t) => {
  let connected = 0, closed = 0;
  t.mock.method(pg.Client.prototype, 'connect', async () => { connected++; });
  t.mock.method(pg.Client.prototype, 'end', async () => { closed++; });
  const connection = { id: 'db', type: 'postgres', host: 'localhost', login: null, password: null,
    schema: null, port: null, description: null, extra: { application_name: 'scheduler', custom: {}, unset: null } };
  const result = await testConnection(connection, createConnectionTestProviderMap());
  assert.equal(result.status, true);
  assert.equal(connected, 1);
  assert.equal(closed, 1);
});

test('connection CLI imports and exports each format with scoped credentials', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'airflow-connection-cli-'));
  const database = 'sqlite:' + join(directory, 'metadata.db');
  const store = createSqliteMetadataStore(join(directory, 'metadata.db'));
  const config = join(directory, 'providers.mjs');
  const originalTesting = process.env.AIRFLOW__CORE__TEST_CONNECTION;
  const originalMultiTeam = process.env.AIRFLOW__CORE__MULTI_TEAM;
  const originalExitCode = process.exitCode;
  process.env.AIRFLOW__CORE__MULTI_TEAM = 'true';
  const lines = [];
  t.mock.method(console, 'log', (...args) => lines.push(args.join(' ')));
  const call = async (...args) => {
    lines.length = 0;
    await runConnectionCli([...args, '--database', database, '--provider-config', config]);
    return lines.join('\n');
  };
  try {
    await store.createTeam('finance');
    await writeFile(config, `export const connectionProviders = [{ name: 'example',
      defaultConnections: [{ connectionId: 'default_db', connType: 'example', host: 'default' }],
      connectionTestProvider: { connectionTypes: ['example'], testConnection: c => 'Connected with ' + c.password }
    }];`);
    await call('add', 'warehouse', '--conn-json', JSON.stringify({ conn_type: 'example', host: 'warehouse',
      login: 'reader', password: "p'ass", port: 5432, extra: { token: 'secret' }, team_name: 'finance' }));
    await call('add', 'uri_db', '--conn-uri', 'postgresql://reader:pass@db.example:5432/app?sslmode=require');
    await call('create-default-connections');
    await call('create-default-connections');
    const hidden = JSON.parse(await call('get', 'warehouse', '--team-name', 'finance', '--output', 'json'))[0];
    assert.equal(hidden.password, '***');
    assert.equal(hidden.extra, '***');
    assert.equal(JSON.parse(await call('get', 'warehouse', '--include-secrets', '--output', 'json'))[0].password, "p'ass");
    assert.equal(JSON.parse(await call('list', '--output', 'json')).length, 3);
    assert.equal(JSON.parse(await call('list', '--show-values', '--output', 'json')).length, 3);
    for (const extension of ['json', 'yaml', 'env']) {
      const path = join(directory, 'connections.' + extension);
      await call('export', path, '--include-secrets');
      assert.ok((await readFile(path, 'utf8')).length > 0);
      assert.match(await call('import', path), /Imported 0 of 3/);
      assert.match(await call('import', path, '--overwrite'), /Imported 3 of 3/);
    }
    process.env.AIRFLOW__CORE__TEST_CONNECTION = 'Enabled';
    assert.equal(await call('test', 'warehouse', '--team-name', 'finance'), 'Connected with ***');
    await call('add', 'untested', '--conn-type', 'unknown');
    assert.match(await call('test', 'untested'), /does not provide/);
    process.exitCode = originalExitCode;
    await call('delete', 'untested', '--yes');
    await assert.rejects(call('get', 'warehouse', '--team-name', 'other'), /not found/);
    await assert.rejects(call('list', '--include-secrets'), /requires --show-values/);
    await assert.rejects(call('export', join(directory, 'unsafe.json')), /include-secrets/);
    await assert.rejects(call('add', 'bad', '--conn-type', 'example', '--conn-uri', 'x'), /Choose connection/);
    await assert.rejects(call('add', 'bad', '--conn-type', 'example', '--conn-port', '70000'), /conn-port/);
    await assert.rejects(call('add', 'bad', '--conn-json', '{'), /JSON is invalid/);
    await assert.rejects(call('add', 'bad', '--conn-json', '{"conn_id":"other","conn_type":"example"}'), /must match/);
    await assert.rejects(call('add', 'bad', '--conn-type', 'example', '--conn-extra', '[]'), /JSON object/);
    await call('delete', 'warehouse', '--yes');
    await call('import', join(directory, 'connections.env'));
    assert.equal((await store.getConnection('warehouse')).teamName, 'finance');
  } finally {
    if (originalTesting === undefined) delete process.env.AIRFLOW__CORE__TEST_CONNECTION;
    else process.env.AIRFLOW__CORE__TEST_CONNECTION = originalTesting;
    if (originalMultiTeam === undefined) delete process.env.AIRFLOW__CORE__MULTI_TEAM;
    else process.env.AIRFLOW__CORE__MULTI_TEAM = originalMultiTeam;
    process.exitCode = originalExitCode;
    await store.close();
    await rm(directory, { recursive: true, force: true });
  }
});

test('connection provider validation and test results preserve secrets', async () => {
  const provider = { name: 'example', airflowProvider: { packageName: 'example', description: 'Example', version: '1' },
    defaultConnections: [{ connectionId: 'db', connType: 'example', extra: { token: 'private' } }] };
  assert.equal(collectAirflowProviderMetadata([provider])[0].providerInfo.package_name, 'example');
  assert.equal(collectProviderDefaultConnections([provider])[0].connectionId, 'db');
  assert.throws(() => collectAirflowProviderMetadata([provider, provider]), /more than once/);
  assert.throws(() => collectProviderDefaultConnections([provider, provider]), /more than once/);
  assert.throws(() => collectProviderDefaultConnections([{ name: 'scoped', defaultConnections: [
    { connectionId: 'db', connType: 'example', teamName: 'finance' },
  ] }]), /global/);
  assert.throws(() => createConnectionTestProviderMap([{ connectionTypes: [' '], testConnection() {} }]), /empty/);
  const custom = { connectionTypes: ['example'], testConnection() { throw new Error('password private'); } };
  assert.throws(() => createConnectionTestProviderMap([custom, { ...custom }]), /more than one/);
  const providers = createConnectionTestProviderMap([custom]);
  const connection = { id: 'db', type: 'example', description: null, host: null, login: null, password: 'password',
    schema: null, port: null, extra: { token: 'private' } };
  const result = await testConnection(connection, providers);
  assert.equal(result.status, false);
  assert.doesNotMatch(result.message, /password|private/);
  assert.equal((await testConnection({ ...connection, type: 'unknown' }, providers)).status, false);
  assert.match((await testConnection({ ...connection, type: 'postgres' }, providers)).message, /requires a host/);
  assert.match((await testConnection({ ...connection, type: 'postgres', host: 'localhost',
    extra: { sslmode: 'invalid' } }, providers)).message, /sslmode/);
  const controller = new AbortController();
  controller.abort();
  assert.match((await testConnection({ ...connection, type: 'postgres', host: 'localhost' }, providers,
    controller.signal)).message, /aborted/);
});
