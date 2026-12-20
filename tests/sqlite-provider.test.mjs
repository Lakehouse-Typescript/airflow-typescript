import assert from 'node:assert/strict';
import { mkdtemp, rm, stat } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join, relative, sep } from 'node:path';
import test from 'node:test';
import { AirflowApiServer, createSqliteMetadataStore, DAG, LocalExecutor, task } from '../dist/index.js';
import { createTaskClient, getConnectionFromEnvironment } from '../dist/task-client.js';
import { runWithTaskContext } from '../dist/context.js';
import { SqliteHook, sqliteConnectionProvider, sqliteConnectionTestProvider, sqliteSqlYamlAdapter } from 'airflow-typescript-provider-sqlite';

const connection = (host, extra = null) => ({
  id: 'orders', type: 'sqlite', host, schema: null, login: null, password: null, port: null, extra,
});

async function withDirectory(action) {
  const directory = await mkdtemp(join(tmpdir(), 'airflow-sqlite-provider-'));
  try { await action(directory); } finally { await rm(directory, { recursive: true, force: true }); }
}

test('SQLite connection URIs preserve absolute, relative and encoded filenames', () => {
  const parse = (uri) => getConnectionFromEnvironment('orders', { AIRFLOW_CONN_ORDERS: uri });
  assert.equal(parse('sqlite:///tmp/My%20Data.db?mode=ro').host, '/tmp/My Data.db');
  assert.deepEqual(parse('sqlite:///tmp/My%20Data.db?mode=ro').extra, { mode: 'ro' });
  assert.equal(parse('sqlite://../data/orders.db').host, '../data/orders.db');
  assert.equal(parse('sqlite://relative/a%23b.db').host, 'relative/a#b.db');
  assert.equal(parse('sqlite://?mode=memory').host, null);
  assert.equal(parse('postgres://user:pass@host/db?sslmode=require').schema, 'db');
  assert.throws(() => parse('sqlite:///bad%ZZ'), /invalid/);
});

test('SQLite hook queries, transactions and closes connections', async () => {
  await withDirectory((directory) => runWithTaskContext({ client: createTaskClient() }, async () => {
    const filename = join(directory, 'orders #1.db');
    const previous = process.env.AIRFLOW_CONN_ORDERS;
    process.env.AIRFLOW_CONN_ORDERS = `sqlite://${filename.split(sep).map(encodeURIComponent).join('/')}`;
    const hook = new SqliteHook({ sqliteConnId: 'orders', connectionTimeoutMs: 100 });
    try {
      await hook.run('create table orders (id integer primary key, status text)');
      const result = await hook.run('insert into orders (status) values (?)', ['ready']);
      assert.equal(result.changes, 1);
      await hook.run('insert into orders (status) values (@status)', { status: 'sent' });
      assert.deepEqual(await hook.getRecords('select status from orders where status != @status order by id',
        { status: 'sent' }), [{ status: 'ready' }]);
      assert.deepEqual(await hook.getFirst('select status from orders where id = ?', [2]), { status: 'sent' });
      assert.equal(await hook.getFirst('select * from orders where id = ?', [3]), null);
      await assert.rejects(hook.run('select * from orders'), /returns rows/);
      for (const parameters of [null, 'invalid', Buffer.from('invalid')]) {
        await assert.rejects(hook.run('select 1', parameters), /parameters/);
      }
      let opened;
      await assert.rejects(hook.withConnection((db) => {
        opened = db;
        db.transaction(() => {
          db.prepare('insert into orders (status) values (?)').run('rolled back');
          throw new Error('rollback');
        })();
      }), /rollback/);
      assert.equal(opened.open, false);
      assert.equal((await hook.getRecords('select * from orders')).length, 2);
      assert.equal(sqliteConnectionTestProvider.testConnection(connection(filename)), 'SQLite connection test succeeded.');
      process.env.AIRFLOW_CONN_ORDERS = JSON.stringify({ conn_type: 'sqlite', host: filename, extra: { mode: 'ro' } });
      assert.equal((await hook.getRecords('select * from orders')).length, 2);
      await assert.rejects(hook.run('insert into orders (status) values (?)', ['blocked']), /readonly/i);
      process.env.AIRFLOW_CONN_ORDERS = JSON.stringify({ conn_type: 'sqlite', host: relative(process.cwd(), filename) });
      assert.equal((await hook.getRecords('select * from orders')).length, 2);
    } finally {
      if (previous === undefined) delete process.env.AIRFLOW_CONN_ORDERS;
      else process.env.AIRFLOW_CONN_ORDERS = previous;
    }
  }));
});

test('SQLite provider validates modes, timeouts, types and connection tests', async () => {
  assert.throws(() => new SqliteHook({ sqliteConnId: ' ' }), /connection ID/);
  assert.throws(() => new SqliteHook({ connectionTimeoutMs: -1 }), /timeout/);
  assert.throws(() => new SqliteHook({ connectionTimeoutMs: 2 ** 31 }), /timeout/);
  assert.throws(() => sqliteConnectionTestProvider.testConnection(connection(null, { mode: 'bad' })), /mode/);
  assert.throws(() => sqliteConnectionTestProvider.testConnection(connection(null, { timeout: 'bad' })), /timeout/);
  assert.throws(() => sqliteConnectionTestProvider.testConnection({ ...connection(null), type: 'mysql' }), /SQLite/);
  const signal = AbortSignal.abort();
  assert.throws(() => sqliteConnectionTestProvider.testConnection(connection(null), { signal }), /aborted/);
  assert.equal(sqliteConnectionTestProvider.testConnection(connection(null, { mode: 'memory' })), 'SQLite connection test succeeded.');
  for (const mode of ['ro', 'rw']) {
    assert.throws(() => sqliteConnectionTestProvider.testConnection(connection(null, { mode })), /require a database file/);
  }
  assert.throws(() => new SqliteHook({ database: '' }), /database/);
  await withDirectory(async (directory) => {
    const missing = join(directory, 'missing.db');
    assert.throws(() => sqliteConnectionTestProvider.testConnection(connection(missing)), /exist|open/i);
    await assert.rejects(stat(missing), { code: 'ENOENT' });
    assert.throws(() => sqliteConnectionTestProvider.testConnection(connection(missing, { mode: 'memory' })), /memory/);
  });
});

test('SQLite SQL adapter handles writes, empty results and scalar bindings', async () => {
  await sqliteSqlYamlAdapter.withConnection({ connectionId: 'orders', database: null, connection: connection(null) }, async (adapter) => {
    assert.equal(await adapter.execute('create table items (value integer)', null, false), null);
    await adapter.executeMany('insert into items values (?)', [[true], [false]], undefined);
    assert.equal(await adapter.execute('select * from items', null, false), null);
    assert.deepEqual(await adapter.firstCell('select value from items where 0', null), { found: false });
    assert.equal(await adapter.firstRow('select value from items where 0', null), null);
    assert.deepEqual(await adapter.firstCell('insert into items values (?)', [3]), { found: false });
    assert.equal(await adapter.firstRow('insert into items values (?)', [4]), null);
    await assert.rejects(async () => adapter.execute('select ?', [{ nested: true }], true), /scalar values/);
    await assert.rejects(async () => adapter.executeMany('select * from items', [[1]]), /must write rows/);
    await assert.rejects(async () => adapter.executeMany('insert into items values (?)', [[5]], AbortSignal.abort()), { name: 'AbortError' });
  });
});

test('SQLite connection cleanup preserves the action error when closing also fails', async () => {
  const actionError = new Error('Action failed');
  const closeError = new Error('Close failed');
  let closes = 0;
  class ClosingHook extends SqliteHook {
    async getConnection() {
      return { open: true, close() { closes++; throw closeError; } };
    }
  }
  const hook = new ClosingHook();
  await assert.rejects(hook.withConnection(() => 'done'), (error) => error === closeError);
  await assert.rejects(hook.withConnection(async () => { throw actionError; }), (error) => error === actionError);
  assert.equal(closes, 2);
});

test('SQLite provider resolves stored connections in tasks and through the API', async () => {
  await withDirectory(async (directory) => {
    const filename = join(directory, 'stored.db');
    const store = createSqliteMetadataStore(':memory:');
    const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test-token', logger: false,
      connectionProviders: [sqliteConnectionProvider] });
    const previous = process.env.AIRFLOW__CORE__TEST_CONNECTION;
    process.env.AIRFLOW__CORE__TEST_CONNECTION = 'Enabled';
    const request = (url, payload) => api.app.inject({ method: 'POST', url, payload,
      headers: { authorization: 'Bearer test-token' } });
    try {
      assert.equal((await request('/api/v2/connections/defaults')).statusCode, 204);
      assert.equal((await store.getTaskConnection('sqlite_default')).type, 'sqlite');
      await store.createConnection({ connectionId: 'orders', connType: 'sqlite', host: filename });
      const work = task('work', async () => {
        const hook = new SqliteHook({ sqliteConnId: 'orders' });
        await hook.run('create table data (value integer)');
        await hook.run('insert into data values (?)', [42]);
        return await hook.getFirst('select value from data');
      });
      const result = await new LocalExecutor({ metadataStore: store }).run(new DAG({ dagId: 'sqlite_provider', tasks: [work] }));
      assert.equal(result.dagRun.state, 'success');
      assert.deepEqual(result.taskInstances[0].result, { value: 42 });
      const response = await request('/api/v2/connections/test', { connection_id: 'orders' });
      assert.equal(response.statusCode, 200, response.body);
      assert.deepEqual(response.json(), { status: true, message: 'SQLite connection test succeeded.' });
      const provider = await api.app.inject({ method: 'GET', url: '/api/v2/providers/airflow-typescript-provider-sqlite',
        headers: { authorization: 'Bearer test-token' } });
      assert.equal(provider.statusCode, 200, provider.body);
    } finally {
      if (previous === undefined) delete process.env.AIRFLOW__CORE__TEST_CONNECTION;
      else process.env.AIRFLOW__CORE__TEST_CONNECTION = previous;
      await api.close();
      await store.close();
    }
  });
});
