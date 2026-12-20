import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import Database from 'better-sqlite3';
import { bindSqlParameters, splitSqlStatements } from '../dist/sql-statements.js';
import { createSqlYamlCheckOperators } from '../dist/sql-yaml-checks.js';
import { createSqlYamlDagOperators } from '../dist/sql-yaml-operator.js';
import { sqliteSqlYamlAdapter } from '../providers/sqlite/dist/index.js';

test('SQL splitting and binding preserve quoted text and comments', () => {
  assert.deepEqual(splitSqlStatements("select ';'; -- comment;\nselect 2;", 'sqlite'), ["select ';'", '-- comment;\nselect 2']);
  assert.deepEqual(splitSqlStatements("select $$a;b$$; /* outer /* inner */ end */ select 2", 'postgres'),
    ['select $$a;b$$', '/* outer /* inner */ end */ select 2']);
  assert.deepEqual(bindSqlParameters("select %s, '%s', 10 %% 3 -- %s", [7], 'postgres'),
    { sql: "select $1, '%s', 10 % 3 -- %s", parameters: [7] });
  assert.deepEqual(bindSqlParameters('select %(a)s, %(b)s, %(a)s', { a: 1, b: 2 }, 'mysql'),
    { sql: 'select ?, ?, ?', parameters: [1, 2, 1] });
  assert.deepEqual(bindSqlParameters('select :x', { x: 1 }, 'sqlite'), { sql: 'select :x', parameters: { x: 1 } });
  for (const [sql, dialect] of [
    ["select 'unterminated", 'sqlite'], ['/* unclosed', 'postgres'],
    ['select $tag$unclosed', 'postgres'], ['CREATE FUNCTION f() BEGIN select 1; end', 'postgres'],
  ]) assert.throws(() => splitSqlStatements(sql, dialect));
  assert.throws(() => bindSqlParameters('select %s', [], 'postgres'), /positional/);
  assert.throws(() => bindSqlParameters('select %(x)s', {}, 'sqlite'), /missing/);
});

test('SQL checks evaluate rows, thresholds, branches and failures', async () => {
  let row = [{ value: 1 }];
  const queries = [];
  const checks = createSqlYamlCheckOperators(async (_context, args) => {
    queries.push(args);
    return typeof row === 'function' ? row(args) : row;
  }, (value) => Boolean(value));
  const context = { logicalDate: new Date('2024-02-29T00:00:00Z') };
  const invoke = (name, settings = {}, args = {}) =>
    checks[name].create('check', {}, settings).invokeWithArguments(context, { sql: 'select 1', conn_id: 'db', ...args });
  await invoke('SQLCheckOperator');
  row = [{ value: 0 }];
  await assert.rejects(invoke('SQLCheckOperator'), /column 1/);
  row = null;
  await assert.rejects(invoke('SQLCheckOperator'), /no rows/);
  row = [{ value: '100', numericText: true }];
  await invoke('SQLValueCheckOperator', { tolerance: 0.05 }, { pass_value: 98 });
  await assert.rejects(invoke('SQLValueCheckOperator', {}, { pass_value: 90 }), /failed/);
  row = [{ value: 'ready' }];
  await invoke('SQLValueCheckOperator', {}, { pass_value: 'ready' });
  row = (args) => [{ value: args.sql === 'select 1' ? 5 : args.sql === 'select min' ? 4 : 6 }];
  await invoke('SQLThresholdCheckOperator', {}, { min_threshold: 'select min', max_threshold: 'select max' });
  await assert.rejects(invoke('SQLThresholdCheckOperator', {}, { min_threshold: 6, max_threshold: 8 }), /failed/);
  row = [{ value: true }, { value: null }];
  await invoke('SQLTableCheckOperator', {
    checks: { positive: { check_statement: 'amount > 0' }, optional: { check_statement: 'id > 0', partition_clause: 'id < 5' } },
    accept_none: true,
  }, { table: 'items', partition_clause: "ds = '2024-02-29'" });
  assert.match(queries.at(-1).sql, /SELECT.*FROM items/);
  row = [{ value: '2', numericText: true }, { value: 10 }];
  await invoke('SQLColumnCheckOperator', {
    column_mapping: { amount: { min: { geq_to: 1, less_than: 5 }, max: { equal_to: 10, tolerance: 0.1 } } },
  }, { table: 'items' });
  row = [{ value: 0 }];
  assert.deepEqual(await invoke('BranchSQLOperator', {}, { follow_task_ids_if_true: 'yes', follow_task_ids_if_false: ['no'] }), ['no']);
  row = [{ value: '1', numericText: true, integerText: true }];
  assert.equal(await invoke('BranchSQLOperator', {}, { follow_task_ids_if_true: 'yes', follow_task_ids_if_false: 'no' }), 'yes');
  row = (args) => [{ value: args.parameters[0] === '2024-02-22' ? 100 : 110 }];
  await invoke('SQLIntervalCheckOperator', { metrics_thresholds: { count: 1.2 } }, { table: 'items' });
  await assert.rejects(invoke('SQLIntervalCheckOperator', {
    metrics_thresholds: { count: 0.05 }, ratio_formula: 'relative_diff',
  }, { table: 'items' }), /failed/);
  for (const action of [
    () => checks.SQLCheckOperator.create('x', {}, { retry_on_failure: 'no' }),
    () => checks.SQLValueCheckOperator.create('x', {}, { tolerance: -1 }),
    () => checks.SQLTableCheckOperator.create('x', {}, { checks: {} }),
    () => checks.SQLColumnCheckOperator.create('x', {}, { column_mapping: { x: { unknown: { equal_to: 1 } } } }),
    () => checks.SQLColumnCheckOperator.create('x', {}, { column_mapping: { x: { min: { greater_than: 4, less_than: 2 } } } }),
    () => checks.SQLIntervalCheckOperator.create('x', {}, { metrics_thresholds: { x: 2 }, ratio_formula: 'bad' }),
  ]) assert.throws(action);
});

test('SQLite SQL operators execute, split and insert rows with transactions', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airflow-sql-yaml-'));
  const file = join(directory, 'data.db');
  const database = new Database(file);
  database.exec('create table items (id integer primary key, name text, data text)');
  database.close();
  const connection = { id: 'db', type: 'sqlite', host: file, schema: null, login: null, password: null, port: null, extra: null };
  const context = { client: { async getConnectionOrThrow() { return connection; } } };
  const operators = createSqlYamlDagOperators([sqliteSqlYamlAdapter]);
  const invoke = (name, settings, args) =>
    operators[name].create('sql', {}, settings).invokeWithArguments(context, { conn_id: 'db', ...args });
  try {
    await invoke('SQLInsertRowsOperator', {}, {
      table_name: 'items', rows: [[1, 'first', { a: 1 }], [2, 'second', null]],
      insert_args: { commit_every: 1 }, preoperator: 'select 1', postoperator: ['select 2'],
    });
    await invoke('SQLInsertRowsOperator', {}, {
      table_name: 'items', columns: ['id', 'name', 'data'], ignored_columns: ['data'],
      rows: [{ id: 1, name: 'updated' }], insert_args: { replace: true },
    });
    const rows = await invoke('SQLExecuteQueryOperator', { split_statements: true, return_last: false }, {
      sql: 'select count(*) from items; select name from items order by id',
    });
    assert.deepEqual(rows, [[[2]], [['updated'], ['second']]]);
    await invoke('SQLCheckOperator', {}, { sql: 'select count(*) from items' });
    await invoke('SQLValueCheckOperator', {}, { sql: 'select count(*) from items', pass_value: 2 });
    await invoke('SQLThresholdCheckOperator', {}, { sql: 'select count(*) from items', min_threshold: 1, max_threshold: 3 });
    assert.deepEqual(await invoke('SQLExecuteQueryOperator', {}, { sql: 'select name from items where id = %s', parameters: [2] }), [['second']]);
    await assert.rejects(invoke('SQLExecuteQueryOperator', {}, { sql: 'insert into items values (1, null, null)' }));
    await assert.rejects(invoke('SQLInsertRowsOperator', {}, {
      table_name: 'items', columns: ['id', 'name'], rows: [[3]],
    }), /width/);
    await assert.rejects(invoke('SQLInsertRowsOperator', {}, {
      table_name: 'items', columns: ['id', 'name'], rows: [{ id: 3 }],
    }), /missing column/);
    assert.throws(() => createSqlYamlDagOperators([]), /adapter/);
    assert.throws(() => createSqlYamlDagOperators([sqliteSqlYamlAdapter, sqliteSqlYamlAdapter]), /unique/);
  } finally { await rm(directory, { recursive: true, force: true }); }
});

test('SQL insert generates PostgreSQL and MySQL replacement statements', async () => {
  for (const dialect of ['postgres', 'mysql']) {
    const calls = [];
    const adapter = {
      connectionTypes: [dialect], dialect,
      async withConnection(_options, action) {
        return await action({
          async begin() { calls.push('begin'); }, async commit() { calls.push('commit'); }, async rollback() { calls.push('rollback'); },
          async execute(sql, parameters, fetch) {
            calls.push([sql, parameters]);
            if (fetch && /pg_index/.test(sql)) return [['id']];
      if (fetch && /pg_attribute|COLUMNS/.test(sql)) return [['id'], ['name']];
            return null;
          },
        });
      },
    };
    const context = { client: { async getConnectionOrThrow() { return { type: dialect }; } } };
    const insert = createSqlYamlDagOperators([adapter]).SQLInsertRowsOperator.create('insert', {}, {});
    await insert.invokeWithArguments(context, {
      conn_id: 'db', table_name: 'items', rows: [[1, 'a'], [2, 'b']],
      insert_args: { replace: true, fast_executemany: true, commit_every: 0 },
    });
    const statement = calls.find((call) => Array.isArray(call) && /INTO/.test(call[0]));
    assert.match(statement[0], dialect === 'postgres' ? /ON CONFLICT.*DO UPDATE/ : /REPLACE INTO/);
    assert.ok(calls.includes('commit'));
  }
});
