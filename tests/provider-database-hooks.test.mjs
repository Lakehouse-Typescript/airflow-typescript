import assert from 'node:assert/strict';
import { createRequire } from 'node:module';
import test from 'node:test';
import pg from 'pg';
import { MongoClient, Db } from 'mongodb';
import { runWithTaskContext } from '../dist/context.js';

const require = createRequire(import.meta.url);
const mysql = require('mysql2/promise');
const redis = require('redis');
const mysqlFactory = mysql.createConnection;
const redisFactory = redis.createClient;
const clusterFactory = redis.createCluster;
let mysqlConnect;
let redisConnect;
let redisCluster;
mysql.createConnection = (...args) => mysqlConnect(...args);
redis.createClient = (...args) => redisConnect(...args);
redis.createCluster = (...args) => redisCluster(...args);
let MySqlHook, mysqlConnectionTestProvider, mysqlSqlYamlAdapter;
let RedisHook, redisConnectionTestProvider;
try {
  ({ MySqlHook, mysqlConnectionTestProvider, mysqlSqlYamlAdapter } = await import('../providers/mysql/dist/index.js'));
  ({ RedisHook, redisConnectionTestProvider } = await import('../providers/redis/dist/index.js'));
} finally {
  mysql.createConnection = mysqlFactory;
  redis.createClient = redisFactory;
  redis.createCluster = clusterFactory;
}
const { PostgresHook, postgresSqlYamlAdapter } = await import('../providers/postgres/dist/index.js');
const { MongoHook, mongoConnectionTestProvider } = await import('../providers/mongo/dist/index.js');

function connection(type, overrides = {}) {
  return {
    id: 'database', type, host: 'db.example.test', port: null, login: 'user',
    password: 'secret', schema: 'warehouse', extra: null, ...overrides,
  };
}

function withConnection(value, action) {
  return runWithTaskContext({ client: {
    async getConnectionOrThrow(id) {
      if (id !== value.id) throw new Error('Connection not found: ' + id);
      return value;
    },
  } }, action);
}

test('MySQL hooks run queries and clean up connections', async () => {
  const calls = [];
  const value = connection('mysql', { extra: { charset: 'utf8mb4', ssl: '{"rejectUnauthorized":true}' } });
  mysqlConnect = async (options) => {
    calls.push(['connect', options]);
    return {
      async execute(sql, values) {
        calls.push(['execute', sql, values]);
        return sql === 'update items' ? [{ affectedRows: 1 }] : [[{ id: 1 }]];
      },
      async query(sql) {
        calls.push(['query', sql]);
        return [[[1, 'item']], [{ columnType: 8 }, { columnType: 253 }]];
      },
      async beginTransaction() { calls.push(['begin']); },
      async commit() { calls.push(['commit']); },
      async rollback() { calls.push(['rollback']); },
      async ping() { calls.push(['ping']); },
      async end() { calls.push(['end']); },
      destroy() { calls.push(['destroy']); },
    };
  };
  await withConnection(value, async () => {
    const hook = new MySqlHook({ mysqlConnId: value.id, schema: 'other', connectionTimeoutMs: 50, initCommand: 'SET x=1' });
    assert.deepEqual(await hook.getFirst('select ?', [1]), { id: 1 });
    assert.deepEqual(await hook.getRecords('select id'), [{ id: 1 }]);
    assert.deepEqual(await hook.run('update items'), { affectedRows: 1 });
    await assert.rejects(hook.getRecords('update items'), /records/);
    await assert.rejects(hook.run(' '), /SQL/);
    await assert.rejects(hook.run('select 1', null), /parameters/);
    await assert.rejects(hook.withConnection(null), /action/);
    await assert.rejects(hook.getConnection({ ...value, id: 'other' }), /does not match/);
    await mysqlSqlYamlAdapter.withConnection({ connectionId: value.id, database: null, connection: value }, async (adapter) => {
      await adapter.begin();
      assert.deepEqual(await adapter.execute('select 1', null, true), [[1, 'item']]);
      assert.deepEqual(await adapter.firstCell('select 1', null), { found: true, value: 1, numericText: true });
      assert.deepEqual(await adapter.firstRow('select 1', null), [
        { value: 1, numericText: true, integerText: true },
        { value: 'item', numericText: false, integerText: false },
      ]);
      await adapter.commit();
      await adapter.rollback();
      await assert.rejects(adapter.execute('select 1', {}, true), /positional/);
    });
  });
  assert.equal(calls[0][1].database, 'other');
  assert.equal(calls[0][1].connectTimeout, 50);
  assert.deepEqual(calls[0][1].ssl, { rejectUnauthorized: true });
  assert.match(await mysqlConnectionTestProvider.testConnection(value), /succeeded/);
  await assert.rejects(mysqlConnectionTestProvider.testConnection(value, { signal: AbortSignal.abort() }), /aborted/);
  for (const overrides of [
    { type: 'postgres' }, { host: null }, { login: null }, { port: 0 },
    { extra: { unix_socket: 3 } }, { extra: { ssl: '' } }, { extra: { ssl: '{bad' } }, { extra: { ssl: 3 } },
  ]) {
    await assert.rejects(new MySqlHook({ mysqlConnId: value.id }).getConnection({ ...value, ...overrides }));
  }
  assert.throws(() => new MySqlHook({ connectionTimeoutMs: -1 }), RangeError);
});

test('Redis hooks configure standalone and clustered clients and close them', async () => {
  const calls = [];
  function fake(options, cluster) {
    calls.push([cluster ? 'cluster' : 'client', options]);
    return {
      on(name, callback) { calls.push(['on', name]); this.errorHandler = callback; },
      async connect() { calls.push(['connect']); },
      async close() { calls.push(['close']); },
      destroy() { calls.push(['destroy']); },
      async ping() { calls.push(['ping']); return 'PONG'; },
    };
  }
  redisConnect = (options) => fake(options, false);
  redisCluster = (options) => fake(options, true);
  const value = connection('redis', { schema: '2', extra: { ssl: true, ssl_cert_reqs: 'optional' } });
  await withConnection(value, async () => {
    const errors = [];
    const hook = new RedisHook({ redisConnId: value.id, connectionTimeoutMs: 100, onError: (error) => errors.push(error) });
    assert.equal(await hook.withConnection(async (client) => {
      client.errorHandler(new Error('socket'));
      return await client.ping();
    }), 'PONG');
    assert.equal(errors[0].message, 'socket');
    await assert.rejects(hook.withConnection(null), /action/);
  });
  assert.equal(calls[0][1].database, 2);
  assert.equal(calls[0][1].socket.tls, true);
  assert.equal(calls[0][1].socket.rejectUnauthorized, false);
  const cluster = connection('redis', { schema: null, extra: { cluster: true, startup_nodes: 'one:6380, [::1]:6381' } });
  await withConnection(cluster, async () => {
    const client = await new RedisHook({ redisConnId: cluster.id }).getConnection();
    await client.close();
  });
  const options = calls.find(([name]) => name === 'cluster')[1];
  assert.deepEqual(options.rootNodes.map((node) => node.socket), [{ host: 'one', port: 6380 }, { host: '::1', port: 6381 }]);
  assert.match(await redisConnectionTestProvider.testConnection(value), /succeeded/);
  await assert.rejects(redisConnectionTestProvider.testConnection(value, { signal: AbortSignal.abort() }), /aborted/);
  for (const overrides of [
    { type: 'mysql' }, { host: '' }, { port: 65536 }, { schema: '-1' },
    { extra: { cluster: true, db: 1 } }, { extra: { cluster: true, startup_nodes: 'bad:0' }, schema: null },
    { extra: { ssl: true, ssl_cert_reqs: 'invalid' } }, { extra: { ssl: 'sometimes' } },
    { extra: { ssl: true, ssl_ca_certs: 42 } },
  ]) {
    await withConnection({ ...value, ...overrides }, async () => {
      await assert.rejects(new RedisHook({ redisConnId: value.id }).getConnection());
    });
  }
  assert.throws(() => new RedisHook({ onError: 1 }), /handler/);
});

test('MySQL accepts the supported SSL option forms', async () => {
  mysqlConnect = async (options) => ({ options, async end() {} });
  const value = connection('mysql');
  const hook = new MySqlHook({ mysqlConnId: value.id });
  for (const [ssl, expected] of [[false, undefined], [true, {}], ['  Amazon RDS  ', 'Amazon RDS'],
    [{ rejectUnauthorized: true }, { rejectUnauthorized: true }]]) {
    const client = await hook.getConnection({ ...value, extra: { ssl } });
    assert.deepEqual(client.options.ssl, expected);
    await client.end();
  }
});

test('Redis closes failed connections and defaults cluster nodes to the connection host', async () => {
  const failure = new Error('Connection failed');
  let destroyed = 0, rootNodes;
  redisConnect = () => ({ on() {}, async connect() { throw failure; }, destroy() { destroyed++; } });
  redisCluster = (options) => {
    rootNodes = options.rootNodes;
    return { on() {}, async connect() {}, async close() {} };
  };
  const value = connection('redis', { schema: null });
  await withConnection(value, async () => {
    await assert.rejects(new RedisHook({ redisConnId: value.id }).getConnection(), (error) => error === failure);
  });
  assert.equal(destroyed, 1);
  await withConnection({ ...value, schema: null, extra: { cluster: true } }, async () => {
    const client = await new RedisHook({ redisConnId: value.id }).getConnection();
    await client.close();
  });
  assert.deepEqual(rootNodes.map((node) => node.socket), [{ host: value.host, port: 6379 }]);
});

test('PostgreSQL hooks handle queries, SSL fallback and SQL adapter transactions', async (t) => {
  const calls = [];
  let failFirst = false;
  t.mock.method(pg.Client.prototype, 'connect', async function () {
    calls.push(['connect', this.connectionParameters.ssl]);
    if (failFirst) {
      failFirst = false;
      throw new Error('The server does not support SSL connections');
    }
  });
  t.mock.method(pg.Client.prototype, 'end', async function () { calls.push(['end']); });
  t.mock.method(pg.Client.prototype, 'query', async function (sql, values) {
    calls.push(['query', sql, values]);
    if (typeof sql === 'string') return { rows: [{ id: 1 }], fields: [] };
    return { rows: [[42, 'item']], fields: [{ dataTypeID: 20 }, { dataTypeID: 25 }] };
  });
  const value = connection('postgres', { extra: { sslmode: 'prefer', application_name: 'test' } });
  await withConnection(value, async () => {
    const hook = new PostgresHook({ postgresConnId: value.id, database: 'other', options: '-c x=1', connectionTimeoutMs: 50 });
    failFirst = true;
    assert.deepEqual(await hook.getFirst('select $1', [1]), { id: 1 });
    assert.equal(calls.filter(([name]) => name === 'connect').length, 2);
    assert.deepEqual(await hook.getRecords('select 1'), [{ id: 1 }]);
    await assert.rejects(hook.run(' '), /SQL/);
    await assert.rejects(hook.run('select 1', null), /parameters/);
    await assert.rejects(hook.withConnection(null), /action/);
    await assert.rejects(hook.getConnection({ ...value, id: 'other' }), /does not match/);
    await postgresSqlYamlAdapter.withConnection({ connectionId: value.id, database: null, connection: value }, async (adapter) => {
      await adapter.begin();
      assert.deepEqual(await adapter.execute('select 1', [1], true), [[42, 'item']]);
      assert.deepEqual(await adapter.firstCell('select 1', null), { found: true, value: 42, numericText: true });
      assert.deepEqual(await adapter.firstRow('select 1', null), [
        { value: 42, numericText: true, integerText: true },
        { value: 'item', numericText: false, integerText: false },
      ]);
      await adapter.commit();
      await adapter.rollback();
      await assert.rejects(adapter.execute('select 1', {}, true), /positional/);
    });
  });
  for (const overrides of [
    { type: 'mysql' }, { host: null }, { login: '' }, { port: 0 },
    { extra: { sslmode: 'wrong' } }, { extra: { ssl: {}, sslmode: 'require' } },
  ]) {
    await assert.rejects(new PostgresHook({ postgresConnId: value.id }).getConnection({ ...value, ...overrides }));
  }
});

test('Mongo hooks share connections and close scoped clients', async (t) => {
  const calls = [];
  t.mock.method(MongoClient.prototype, 'connect', async function () { calls.push('connect'); return this; });
  t.mock.method(MongoClient.prototype, 'close', async function () { calls.push('close'); });
  t.mock.method(Db.prototype, 'command', async function (command) { calls.push(command); return { ok: 1 }; });
  const value = connection('mongo', { schema: 'warehouse?authSource=admin', extra: { tls: true } });
  await withConnection(value, async () => {
    const hook = new MongoHook({ mongoConnId: value.id, connectionTimeoutMs: 100 });
    const [first, second] = await Promise.all([hook.getConnection(), hook.getConnection()]);
    assert.equal(first, second);
    assert.equal((await hook.getDatabase()).databaseName, 'warehouse');
    assert.equal((await hook.getCollection('items')).collectionName, 'items');
    assert.equal(await hook.withDatabase((db) => db.databaseName, 'other'), 'other');
    assert.equal(await hook.withCollection('items', (collection) => collection.collectionName), 'items');
    assert.equal(await hook.withConnection(() => 42), 42);
    await assert.rejects(hook.withConnection(() => { throw new Error('action failed'); }), /action failed/);
    await assert.rejects(hook.getCollection(''), /collection name/);
    await assert.rejects(hook.withDatabase(null), /action/);
    await hook.close();
    await hook.close();
  });
  assert.match(await mongoConnectionTestProvider.testConnection(value), /succeeded/);
  assert.deepEqual(calls.at(-2), { ping: 1 });
  await assert.rejects(mongoConnectionTestProvider.testConnection(value, { signal: AbortSignal.abort() }), /aborted/);
  for (const overrides of [
    { type: 'mysql' }, { host: '' }, { port: 0 }, { host: 'bad host' },
    { host: '[bad]' }, { host: 'one:1', port: 2 }, { login: null },
    { extra: { auth: {} } }, { schema: 'bad/name' }, { extra: { ssl: true, tls: false } },
    { extra: { allow_insecure: true } }, { extra: { tls: true, allow_insecure: true, tlsAllowInvalidCertificates: true } },
  ]) {
    await assert.rejects(mongoConnectionTestProvider.testConnection({ ...value, ...overrides }));
  }
});

test('Mongo connections recover from failures and close on cancellation', async (t) => {
  let connect = async function () { return this; };
  let close = async () => {};
  let closes = 0;
  t.mock.method(MongoClient.prototype, 'connect', function () { return connect.call(this); });
  t.mock.method(MongoClient.prototype, 'close', async () => { closes++; await close(); });
  t.mock.method(Db.prototype, 'command', async () => ({ ok: 1 }));
  const value = connection('mongo');
  await withConnection(value, async () => {
    const hook = new MongoHook({ mongoConnId: value.id });
    connect = async () => { throw new Error('connect failed'); };
    close = async () => { throw new Error('close failed'); };
    await assert.rejects(hook.getConnection(), /connect failed/);
    close = async () => {};
    connect = async function () { return this; };
    assert.ok(await hook.getConnection());
    await hook.close();
    await assert.rejects(new MongoHook({ mongoConnId: value.id, databaseName: 'bad/name' }).getDatabase(), /database name/);
  });
  await withConnection({ ...value, schema: null }, async () => {
    await assert.rejects(new MongoHook({ mongoConnId: value.id }).getDatabase(), /Set a MongoDB database name/);
  });
  close = async () => { throw new Error('close failed'); };
  await assert.rejects(mongoConnectionTestProvider.testConnection(value), /close failed/);
  connect = async () => { throw new Error('connect failed'); };
  await assert.rejects(mongoConnectionTestProvider.testConnection(value), /connect failed/);

  let started, finish;
  const connected = new Promise((resolve) => { started = resolve; });
  connect = function () { started(); return new Promise((resolve) => { finish = () => resolve(this); }); };
  close = async () => {};
  const controller = new AbortController();
  const pending = mongoConnectionTestProvider.testConnection(value, { signal: controller.signal });
  await connected;
  const previousCloses = closes;
  controller.abort();
  await assert.rejects(pending, /aborted/);
  assert.equal(closes, previousCloses + 1);
  finish();
});

test('Mongo connection options accept IPv6 and validate host and TLS settings', async (t) => {
  t.mock.method(MongoClient.prototype, 'connect', async function () { return this; });
  t.mock.method(MongoClient.prototype, 'close', async () => {});
  t.mock.method(Db.prototype, 'command', async () => ({ ok: 1 }));
  const value = connection('mongo');
  for (const overrides of [
    { host: '[::1]:27017' }, { host: '::1' }, { schema: null },
    { extra: { tls: 'true', allow_insecure: 'true' } }, { extra: { ssl: 'false', tls: 'false' } },
  ]) assert.match(await mongoConnectionTestProvider.testConnection({ ...value, ...overrides }), /succeeded/);
  for (const overrides of [
    { host: 'one,two', extra: { srv: true } }, { host: '127.0.0.1', extra: { srv: true } },
    { host: 'localhost:70000' }, { host: 'bad:host' }, { extra: { tls: 'yes' } },
    { schema: 'warehouse?authSource=admin', extra: { authSource: 'other' } },
  ]) await assert.rejects(mongoConnectionTestProvider.testConnection({ ...value, ...overrides }));
});

test('MySQL connection tests close late connections after cancellation', async () => {
  const value = connection('mysql');
  let finish, destroyed = 0, closed = 0;
  mysqlConnect = () => new Promise((resolve) => { finish = resolve; });
  const controller = new AbortController();
  const pending = mysqlConnectionTestProvider.testConnection(value, { signal: controller.signal });
  controller.abort();
  await assert.rejects(pending, /aborted/);
  finish({ destroy() { destroyed++; }, async end() { closed++; } });
  await Promise.resolve();
  assert.equal(destroyed, 1);
  assert.equal(closed, 0);
});

test('MySQL preserves connection errors when cleanup also fails', async () => {
  const value = connection('mysql');
  let closes = 0;
  const closeError = new Error('close failed');
  const actionError = new Error('query failed');
  mysqlConnect = async () => ({
    async ping() {}, async execute() { throw actionError; },
    async end() { closes++; throw closeError; },
  });
  await assert.rejects(mysqlConnectionTestProvider.testConnection(value), (error) => error === closeError);
  await assert.rejects(new MySqlHook({ mysqlConnId: value.id, initCommand: 'SET x=1' }).getConnection(value),
    (error) => error === actionError);
  mysqlConnect = async () => ({ async ping() { throw actionError; }, async end() { closes++; throw closeError; } });
  await assert.rejects(mysqlConnectionTestProvider.testConnection(value), (error) => error === actionError);
  assert.equal(closes, 3);
});

test('Redis connection tests cancel pending connections and clean up failed pings', async () => {
  const value = connection('redis', { schema: null });
  let destroyed = 0, closed = 0;
  const client = {
    on() {}, connect: () => new Promise(() => {}), async ping() {},
    destroy() { destroyed++; }, async close() { closed++; },
  };
  redisConnect = () => client;
  const controller = new AbortController();
  const pending = redisConnectionTestProvider.testConnection(value, { signal: controller.signal });
  controller.abort();
  await assert.rejects(pending, /aborted/);
  assert.ok(destroyed >= 1);
  assert.equal(closed, 0);
  const pingError = new Error('ping failed');
  client.connect = async () => {};
  client.ping = async () => { throw pingError; };
  const previous = destroyed;
  await assert.rejects(redisConnectionTestProvider.testConnection(value), (error) => error === pingError);
  assert.equal(destroyed, previous + 1);
  client.ping = async () => {};
  client.close = async () => { throw new Error('close failed'); };
  await assert.rejects(redisConnectionTestProvider.testConnection(value), /close failed/);
});
