import assert from 'node:assert/strict';
import test from 'node:test';
import { createSqlYamlInsertOperator } from '../dist/sql-yaml-insert.js';

function fixture(dialect) {
  const calls = [];
  let failure;
  const session = {
    async begin() { calls.push('begin'); },
    async commit() { calls.push('commit'); },
    async rollback() { calls.push('rollback'); },
    async execute(sql, parameters, fetch) {
      calls.push([sql, parameters, fetch]);
      if (failure && !fetch) throw failure;
      if (fetch && /pg_index/.test(sql)) return [['id']];
      if (fetch) return [['id'], ['name'], ['metadata']];
    },
    async executeMany(sql, rows) { calls.push([sql, rows, 'many']); if (failure) throw failure; },
  };
  const operator = createSqlYamlInsertOperator(async (_context, _args, autocommit, action) => {
    calls.push(['connection', autocommit]);
    return await action(session, dialect);
  });
  const invoke = (args, context = {}) => operator.create('insert', {}, {}).invokeWithArguments(context,
    { conn_id: 'db', table_name: 'items', ...args });
  return { calls, session, invoke, fail(error) { failure = error; } };
}

for (const dialect of ['sqlite', 'mysql', 'postgres']) {
  test(`SQL insert discovers ${dialect} columns and handles batches`, async () => {
    const { calls, invoke } = fixture(dialect);
    await invoke({ schema: 'sales', rows: [[1, 'first', { nested: true }], { id: 2, name: 'second' }],
      ignored_columns: ['metadata'], preoperator: ['prepare'], postoperator: 'finish',
      insert_args: { commit_every: 1, replace: true, fast_executemany: true } });
    const statements = calls.filter((call) => Array.isArray(call) && call[0] !== 'connection');
    assert.ok(statements.some(([sql, , fetch]) => fetch === true && /SELECT/.test(sql)));
    assert.ok(statements.some(([sql]) => sql === 'prepare'));
    assert.ok(statements.some(([sql]) => sql === 'finish'));
    const inserts = statements.filter(([sql]) => /^(INSERT|REPLACE)/.test(sql));
    assert.equal(inserts.length, 2);
    assert.match(inserts[0][0], dialect === 'postgres' ? /ON CONFLICT.*DO UPDATE/ :
      dialect === 'mysql' ? /REPLACE INTO/ : /INSERT OR REPLACE INTO/);
    assert.deepEqual(inserts[0][1], dialect === 'postgres' ? [1, 'first'] : [[1, 'first']]);
    assert.deepEqual(inserts[1][1], dialect === 'postgres' ? [2, 'second'] : [[2, 'second']]);
    assert.equal(calls.filter((call) => call === 'begin').length, calls.filter((call) => call === 'commit').length);
  });
}

test('SQL insert preserves failures and validates row and option boundaries', async () => {
  const { calls, session, invoke, fail } = fixture('postgres');
  await assert.rejects(invoke({ rows: [] }), { name: 'TaskSkippedError' });
  for (const args of [
    { rows: 'wrong' }, { rows: [1] }, { rows: [[1]], table_name: 'a.b.c' },
    { rows: [[1]], table_name: '' }, { rows: [[1]], table_name: 'items\0' },
    { rows: [[1]], columns: [''] },
    { rows: [[1]], table_name: 'a.b', schema: 'other' }, { rows: [[1]], columns: ['id', 'id'] },
    { rows: [[1]], columns: ['id'], ignored_columns: ['id'] },
    { rows: [[1]], columns: ['id', 'name'] }, { rows: [{ id: 1 }], columns: ['id', 'name'] },
    { rows: [[1]], columns: ['id'], preoperator: [3] },
    { rows: [[1]], columns: ['id'], insert_args: { commit_every: -1 } },
    { rows: [[1]], columns: ['id'], insert_args: { replace: 'yes' } },
  ]) await assert.rejects(invoke(args));

  await invoke({ rows: [[1]], columns: ['id'], insert_args: { replace: true, replace_index: 'id', replace_target: [] } });
  assert.ok(calls.some((call) => Array.isArray(call) && /DO NOTHING/.test(call[0])));
  const error = new Error('insert failed');
  fail(error);
  session.rollback = async () => { calls.push('rollback'); throw new Error('rollback failed'); };
  await assert.rejects(invoke({ rows: [[1]], columns: ['id'], postoperator: 'finish' }), (actual) => actual === error);
  assert.equal(calls.at(-1), 'rollback');
  assert.equal(calls.some((call) => Array.isArray(call) && call[0] === 'finish'), false);
});

test('SQL insert rejects malformed column metadata before writing rows', async () => {
  for (const metadata of [null, [{ name: 'id' }], [['']], [['id'], ['id']]]) {
    const { calls, session, invoke } = fixture('sqlite');
    session.execute = async (sql, parameters, fetch) => {
      calls.push([sql, parameters, fetch]);
      return metadata;
    };
    await assert.rejects(invoke({ rows: [[1]] }), /SQL column metadata/);
    assert.equal(calls.at(-1), 'rollback');
    assert.equal(calls.some((call) => Array.isArray(call) && /^INSERT/.test(call[0])), false);
  }
});
