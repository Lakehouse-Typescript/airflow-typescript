import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { runWithTaskContext } from '../dist/context.js';
import { HttpHook, HttpResponseError, httpConnectionTestProvider } from '../providers/http/dist/index.js';
import { SqliteHook, sqliteConnectionTestProvider, sqliteSqlYamlAdapter } from '../providers/sqlite/dist/index.js';
import { createAwsClientOptions, awsConnectionTestProvider } from '../providers/aws/dist/index.js';
import {
  createGoogleCloudAuthClient, readGoogleCloudAuthConfiguration, readGoogleCloudImpersonationChain,
} from '../providers/gcp/dist/index.js';

function connection(type, extra = {}) {
  return { id: 'local', type, host: null, schema: null, login: null, password: null, port: null, extra: null, ...extra };
}

function withConnection(value, action) {
  const client = {
    async getConnection(id) { return id === value.id ? value : null; },
    async getConnectionOrThrow(id) {
      if (id !== value.id) throw new Error('Connection not found: ' + id);
      return value;
    },
  };
  return runWithTaskContext({ client }, action);
}

test('SQLite hook executes queries and its YAML adapter manages transactions', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airflow-sqlite-hook-'));
  const database = join(directory, 'data.db');
  const value = connection('sqlite', { host: database });
  const hook = new SqliteHook({ sqliteConnId: value.id, connectionTimeoutMs: 1000 });
  try {
    await withConnection(value, async () => {
      await hook.run('create table items (id integer primary key, name text)');
      await hook.run('insert into items values (?, ?)', [1, 'first']);
      await hook.run('insert into items values (@id, @name)', { id: 2, name: 'second' });
      assert.deepEqual(await hook.getFirst('select name from items where id = ?', [1]), { name: 'first' });
      assert.deepEqual(await hook.getRecords('select name from items order by id'), [{ name: 'first' }, { name: 'second' }]);
      assert.equal(await hook.getFirst('select name from items where id = 99'), null);
      await assert.rejects(hook.run('select * from items'), /returns rows/);
      await assert.rejects(hook.getRecords(' '), /contain SQL/);
      await assert.rejects(hook.withConnection(null), /action/);
    });
    assert.match(sqliteConnectionTestProvider.testConnection(value), /succeeded/);
    assert.throws(() => sqliteConnectionTestProvider.testConnection(value, { signal: AbortSignal.abort() }), /aborted/);
    await assert.rejects(hook.getConnection({ ...value, id: 'other' }), /does not match/);
    assert.throws(() => new SqliteHook({ connectionTimeoutMs: -1 }), RangeError);
    await sqliteSqlYamlAdapter.withConnection({ connectionId: value.id, connection: value, database, autocommit: false },
      async (session) => {
        await session.begin();
        await session.executeMany('insert into items values (?, ?)', [[3, 'third'], [4, 'fourth']]);
        await session.commit();
        await session.begin();
        await session.execute('insert into items values (:id, :name)', { id: 5, name: 'discarded' }, false);
        await session.rollback();
        assert.deepEqual(await session.firstCell('select name from items where id = ?', [3]), { found: true, value: 'third' });
        assert.deepEqual(await session.firstCell('select name from items where id = 5', null), { found: false });
        assert.deepEqual(await session.firstRow('select name from items where id = 4', null), [{ value: 'fourth' }]);
        assert.equal(await session.firstRow('select name from items where id = 5', null), null);
        assert.deepEqual(await session.execute('select name from items where id = 1', null, true), [['first']]);
        assert.equal(await session.execute('select name from items', null, false), null);
        await assert.rejects(async () => session.executeMany('select * from items', []), /must write rows/);
      });
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});

test('HTTP hook combines connection and request settings and handles response errors', async (t) => {
  const value = connection('http', {
    host: 'https://example.test/api', login: 'user', password: 'pass',
    extra: { headers: { 'x-default': 'base', 'x-shared': 'base' } },
  });
  const requests = [];
  const fetch = async (url, options) => {
    requests.push({ url, options });
    return new Response('response', { status: url.includes('missing') ? 404 : 200 });
  };
  const hook = new HttpHook({ httpConnId: value.id, connection: value, method: 'get', fetch });
  const response = await hook.run('items', {
    query: new URLSearchParams([['q', 'a b'], ['q', 'c']]), headers: { 'x-shared': 'request' },
  });
  assert.equal(await response.text(), 'response');
  assert.equal(requests[0].url, 'https://example.test/api/items?q=a+b&q=c');
  assert.equal(requests[0].options.method, 'GET');
  assert.equal(requests[0].options.headers.get('authorization'), 'Basic ' + Buffer.from('user:pass').toString('base64'));
  assert.equal(requests[0].options.headers.get('x-shared'), 'request');
  await assert.rejects(hook.run('missing'), (error) => error instanceof HttpResponseError && error.status === 404);
  assert.equal((await hook.run('missing', { checkResponse: false })).status, 404);
  await assert.rejects(hook.run('items', { method: 'bad method' }), /HTTP method/);
  assert.throws(() => new HttpHook({ httpConnId: 'other', connection: value }), /does not match/);
  t.mock.method(globalThis, 'fetch', fetch);
  assert.match(await httpConnectionTestProvider.testConnection(value), /succeeded/);
});

test('cloud connection options resolve overrides and validate configurations', async () => {
  const aws = connection('aws', { login: 'access', password: 'secret', extra: {
    aws_session_token: 'token', region_name: 'eu-west-1', endpoint_url: 'storage.example.test',
  } });
  assert.deepEqual(createAwsClientOptions(aws, 'eu-central-1'), {
    region: 'eu-central-1', endpoint: 'https://storage.example.test',
    credentials: { accessKeyId: 'access', secretAccessKey: 'secret', sessionToken: 'token' },
  });
  assert.deepEqual(createAwsClientOptions(connection('aws')), {});
  assert.throws(() => createAwsClientOptions(connection('aws', { login: 'access' })), /provided together/);
  assert.throws(() => createAwsClientOptions(connection('aws', { extra: { aws_session_token: 'token' } })), /requires/);
  assert.throws(() => createAwsClientOptions(connection('aws', { extra: { endpoint_url: 'ftp://example.test' } })), /HTTP/);
  await assert.rejects(awsConnectionTestProvider.testConnection(aws, { signal: AbortSignal.abort() }), /aborted/);

  const google = connection('google_cloud_platform', { extra: {
    project_id: 'project', quota_project_id: 'quota', scope: 'scope-a, scope-b',
    impersonation_chain: 'first@example.test, last@example.test',
  } });
  const config = readGoogleCloudAuthConfiguration(google, { projectId: 'override' });
  assert.equal(config.projectId, 'override');
  assert.equal(config.quotaProjectId, 'quota');
  assert.deepEqual(config.googleAuthOptions.scopes, ['scope-a', 'scope-b']);
  assert.deepEqual(config.impersonationChain, ['first@example.test', 'last@example.test']);
  assert.equal(await createGoogleCloudAuthClient({ ...config, nativeAuthClientProvided: true }), undefined);
  assert.equal(await createGoogleCloudAuthClient(readGoogleCloudAuthConfiguration(connection('google_cloud_platform'))), undefined);
  assert.deepEqual(readGoogleCloudImpersonationChain([' first ', 'last']), ['first', 'last']);
  assert.throws(() => readGoogleCloudImpersonationChain('first,,last'), /impersonation_chain/);
  assert.throws(() => readGoogleCloudAuthConfiguration(connection('google_cloud_platform', {
    extra: { key_path: '/key', keyfile_dict: { client_email: 'a', private_key: 'b' } },
  })), /only one/);
  assert.throws(() => readGoogleCloudAuthConfiguration(connection('google_cloud_platform', {
    extra: { keyfile_dict: '{invalid' },
  })), /valid JSON/);
  assert.throws(() => readGoogleCloudAuthConfiguration(connection('google_cloud_platform', {
    extra: { api_key: 'key', key_path: '/key' },
  })), /cannot be combined/);
});
