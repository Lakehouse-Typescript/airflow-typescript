import assert from 'node:assert/strict';
import test from 'node:test';
import pg from 'pg';
import { PostgresHook } from '../providers/postgres/dist/index.js';

const connection = {
  id: 'warehouse', type: 'postgres', host: '/var/run/postgresql', port: 5434,
  login: 'reader', password: null, schema: 'reports', extra: null,
};

test('PostgreSQL hook validates options and connection extras', async () => {
  for (const options of [
    { postgresConnId: '' }, { postgresConnId: 'x'.repeat(251) }, { options: 1 },
    { database: ' ' }, { database: 1 }, { connectionTimeoutMs: -1 }, { connectionTimeoutMs: 1.5 },
  ]) assert.throws(() => new PostgresHook(options));

  const hook = new PostgresHook({ postgresConnId: connection.id });
  for (const extra of [{ sslmode: 1 }, { sslmode: 'unsupported' }, { ssl: {}, sslrootcert: 'root.pem' }]) {
    await assert.rejects(hook.getConnection({ ...connection, extra }), TypeError);
  }
  await assert.rejects(hook.getConnection({ ...connection, port: 65536 }), RangeError);
});

test('PostgreSQL hook preserves action errors and limits SSL retries', async (t) => {
  const calls = [];
  let connectErrors = [];
  let closeError;
  t.mock.method(pg.Client.prototype, 'connect', async function () {
    calls.push(['connect', this.connectionParameters]);
    if (connectErrors.length) throw connectErrors.shift();
  });
  t.mock.method(pg.Client.prototype, 'end', async function () {
    calls.push(['end']);
    if (closeError) throw closeError;
  });
  const hook = new PostgresHook({
    postgresConnId: connection.id, database: 'archive', options: '-c x=1', connectionTimeoutMs: 25,
  });

  connectErrors = [new Error('server rejected connection: no encryption')];
  const client = await hook.getConnection({
    ...connection,
    extra: { sslmode: 'allow', host: 'ignored', application_name: 'reports', unused: null },
  });
  assert.equal(calls.filter(([name]) => name === 'connect').length, 2);
  assert.equal(calls[0][1].host, connection.host);
  assert.equal(calls[0][1].port, 5434);
  assert.equal(calls[0][1].database, 'archive');
  await client.end();
  const unencrypted = await hook.getConnection({ ...connection, extra: { sslmode: 'disable', sslcert: 'unused.pem' } });
  await unencrypted.end();

  const actionError = new Error('query failed');
  closeError = new Error('close failed');
  await assert.rejects(hook.withConnection(() => { throw actionError; }, connection), (error) => error === actionError);
  await assert.rejects(hook.withConnection(() => 1, connection), (error) => error === closeError);
  closeError = undefined;

  for (const error of [new Error('authentication failed'), 'connection failed']) {
    connectErrors = [error];
    const before = calls.filter(([name]) => name === 'connect').length;
    await assert.rejects(hook.getConnection({ ...connection, extra: { sslmode: 'prefer' } }), (actual) => actual === error);
    assert.equal(calls.filter(([name]) => name === 'connect').length, before + 1);
  }
});
