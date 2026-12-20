import assert from 'node:assert/strict';
import test from 'node:test';
import { Client } from 'pg';
import { createConnectionTestProviderMap, testConnection } from '../dist/connection-testing.js';

test('the PostgreSQL connection test closes clients after success and failure', async (t) => {
  const providers = createConnectionTestProviderMap();
  const connection = { id: 'warehouse', type: 'postgres', host: 'localhost', port: 5432,
    login: 'reader', password: null, schema: 'reports', extra: { sslmode: 'require', application_name: 'test' } };
  const calls = [];
  let failure;
  t.mock.method(Client.prototype, 'connect', async function () {
    calls.push(['connect', this.connectionParameters.database, this.connectionParameters.port]);
    if (failure) throw failure;
  });
  t.mock.method(Client.prototype, 'end', async () => { calls.push(['end']); });
  assert.deepEqual(await testConnection(connection, providers), { status: true, message: 'Connection test succeeded.' });
  failure = new Error('Database unavailable');
  assert.deepEqual(await testConnection(connection, providers), { status: false, message: 'Database unavailable' });
  assert.deepEqual(calls, [
    ['connect', 'reports', 5432], ['end'], ['connect', 'reports', 5432], ['end'],
  ]);
});
