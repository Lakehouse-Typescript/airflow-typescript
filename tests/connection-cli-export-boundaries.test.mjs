import assert from 'node:assert/strict';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { createSqliteMetadataStore } from '../dist/index.js';
import { runAdminCli } from '../dist/admin-cli.js';
import { runConnectionCli } from '../dist/connection-cli.js';

test('connection exports preserve identifiers that need JSON or YAML', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'airflow-connection-export-'));
  const database = join(directory, 'metadata.db');
  const store = createSqliteMetadataStore(database);
  const previous = process.env.AIRFLOW__CORE__MULTI_TEAM;
  const testing = process.env.AIRFLOW__CORE__TEST_CONNECTION;
  process.env.AIRFLOW__CORE__MULTI_TEAM = 'true';
  delete process.env.AIRFLOW__CORE__TEST_CONNECTION;
  t.mock.method(console, 'log', () => {});
  const call = (...args) => runConnectionCli([...args, '--database', 'sqlite:' + database]);
  const output = join(directory, 'connections.env');
  try {
    await assert.rejects(call('import', output, '--file-format', 'csv'), /file-format/);
    await assert.rejects(call('test', 'db'), /Connection testing is disabled/);
    await assert.rejects(runAdminCli('variables', ['list', '--hide-sensitive']), /requires --show-values/);
    await assert.rejects(runAdminCli('variables', ['export', output]), /include-secrets/);

    await store.createConnection({ connectionId: 'dash-id', connType: 'example' });
    await assert.rejects(call('export', output, '--include-secrets'), /connection IDs.*environment names/);
    await store.deleteConnection('dash-id');
    await store.createTeam('finance-team');
    await store.createConnection({ connectionId: 'db', connType: 'example', teamName: 'finance-team' });
    await assert.rejects(call('export', output, '--include-secrets'), /team names.*environment names/);
    await call('export', join(directory, 'connections.json'), '--include-secrets');

    const missingTeam = join(directory, 'missing.env');
    await writeFile(missingTeam, `AIRFLOW_CONN__missing___DB='{"conn_type":"example"}'\n`);
    await assert.rejects(call('import', missingTeam), /one existing team/);
  } finally {
    if (previous === undefined) delete process.env.AIRFLOW__CORE__MULTI_TEAM;
    else process.env.AIRFLOW__CORE__MULTI_TEAM = previous;
    if (testing === undefined) delete process.env.AIRFLOW__CORE__TEST_CONNECTION;
    else process.env.AIRFLOW__CORE__TEST_CONNECTION = testing;
    await store.close();
    await rm(directory, { recursive: true, force: true });
  }
});

test('connection lookup reads a configured environment connection', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'airflow-connection-env-'));
  const previous = process.env.AIRFLOW_CONN_SAMPLE;
  process.env.AIRFLOW_CONN_SAMPLE = JSON.stringify({ conn_type: 'example', host: 'example.test' });
  const lines = [];
  t.mock.method(console, 'log', (...args) => lines.push(args.join(' ')));
  try {
    await runConnectionCli(['get', 'sample', '--database', 'sqlite:' + join(directory, 'metadata.db'), '--output', 'json']);
    const [connection] = JSON.parse(lines[0]);
    assert.equal(connection.conn_type, 'example');
    assert.equal(connection.host, 'example.test');
  } finally {
    if (previous === undefined) delete process.env.AIRFLOW_CONN_SAMPLE;
    else process.env.AIRFLOW_CONN_SAMPLE = previous;
    await rm(directory, { recursive: true, force: true });
  }
});
