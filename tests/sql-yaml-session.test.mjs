import assert from 'node:assert/strict';
import test from 'node:test';
import { createSqlYamlDagOperators } from '../dist/sql-yaml-operator.js';

test('SQL YAML sessions normalize results, honor transactions and preserve failures', async () => {
  const calls = [];
  let result;
  let failure;
  const session = {
    async begin() { calls.push('begin'); },
    async commit() { calls.push('commit'); },
    async rollback() { calls.push('rollback'); },
    async execute(sql, parameters, fetch) {
      calls.push([sql, parameters, fetch]);
      if (failure) throw failure;
      return result;
    },
  };
  const adapter = { connectionTypes: ['example'], dialect: 'sqlite',
    async withConnection(options, action) { calls.push(options.database); return await action(session); } };
  const context = { client: { async getConnectionOrThrow(id) { return { id, type: 'EXAMPLE' }; } } };
  const operators = createSqlYamlDagOperators([adapter]);
  const invoke = (name, settings, args, ctx = context, options = {}) =>
    operators[name].create('query', options, settings).invokeWithArguments(ctx, { conn_id: 'db', ...args });
  result = [[1n, 9007199254740993n, new Date(0), Buffer.from('abc'), { nested: [true, null] }]];
  assert.deepEqual(await invoke('SQLExecuteQueryOperator', {}, { sql: 'select 1', database: 'db' }),
    [[1, '9007199254740993', '1970-01-01T00:00:00.000Z', 'YWJj', { nested: [true, null] }]]);
  assert.deepEqual(calls.splice(0), ['db', 'begin', ['select 1', null, true], 'commit']);
  result = null;
  assert.equal(await invoke('SQLExecuteQueryOperator', { autocommit: true }, { sql: 'update t' }), null);
  assert.deepEqual(calls.splice(0), [null, ['update t', null, true]]);
  await invoke('SQLExecuteQueryOperator', {}, { sql: 'update t' }, context, { doXcomPush: false });
  assert.deepEqual(calls.splice(0), [null, 'begin', ['update t', null, false], 'commit']);
  failure = new Error('query failed');
  await assert.rejects(invoke('SQLExecuteQueryOperator', {}, { sql: 'select 1' }), /query failed/);
  assert.deepEqual(calls.splice(0), [null, 'begin', ['select 1', null, true], 'rollback']);
  failure = null;
  const cycle = {}; cycle.self = cycle;
  for (const value of [cycle, NaN, new Map()]) {
    result = value;
    await assert.rejects(invoke('SQLExecuteQueryOperator', {}, { sql: 'select 1' }), /SQL results|Unsupported/);
  }
  for (const args of [{ sql: [] }, { sql: 1 }, { sql: 'select 1', parameters: 3 },
    { sql: 'select 1', hook_params: { x: 1 } }, { sql: 'select 1', conn_id: '' }, { sql: 'select 1', database: '' }]) {
    await assert.rejects(invoke('SQLExecuteQueryOperator', {}, args));
  }
  await assert.rejects(invoke('SQLExecuteQueryOperator', {}, { sql: 'select 1' }, {
    client: { async getConnectionOrThrow() { return { type: 'unknown' }; } },
  }), /No SQL YAML adapter/);
  const controller = new AbortController(); controller.abort(new Error('cancelled'));
  await assert.rejects(invoke('SQLExecuteQueryOperator', {}, { sql: 'select 1' },
    { ...context, signal: controller.signal }), /cancelled/);
  assert.throws(() => createSqlYamlDagOperators([{ ...adapter, dialect: 'bad' }]), /Invalid/);
  assert.throws(() => operators.SQLExecuteQueryOperator.create('x', {}, { unsupported: true }), /Unsupported/);
});

test('SQL sensors support direct cells and row fallbacks', async () => {
  let rows = [];
  const session = { async begin() {}, async commit() {}, async rollback() {}, async execute() { return rows; } };
  const adapter = { connectionTypes: ['db'], dialect: 'sqlite', async withConnection(_, action) { return await action(session); } };
  const context = { client: { async getConnectionOrThrow() { return { type: 'db' }; } } };
  const operators = createSqlYamlDagOperators([adapter]);
  const poke = (settings = {}) => operators.SqlSensor.create('sensor', {}, { deferrable: false, ...settings })
    .invokeWithArguments(context, { conn_id: 'db', sql: 'select 1' });
  assert.equal(await poke(), false);
  await assert.rejects(poke({ fail_on_empty: true }), /no rows/);
  rows = [[1]]; assert.equal(await poke(), true);
  rows = [false]; await assert.rejects(poke(), /row arrays/);
  session.firstCell = async () => ({ found: true, value: '0.000', numericText: true });
  assert.equal(await poke(), false);
  session.firstCell = async () => ({ found: true, value: '1.25', numericText: true });
  assert.equal(await poke(), true);
  session.firstRow = async () => [{ value: true }];
  await operators.SQLCheckOperator.create('check', {}, {}).invokeWithArguments(context, { conn_id: 'db', sql: 'select 1' });
  assert.throws(() => operators.SqlSensor.create('sensor', {}, { mode: 'bad' }), /mode/);
});

test('SQL checks use row results when an adapter has no direct row reader', async () => {
  let rows;
  const session = { async begin() {}, async commit() {}, async rollback() {}, async execute() { return rows; } };
  const adapter = { connectionTypes: ['db'], dialect: 'sqlite', async withConnection(_, action) { return await action(session); } };
  const context = { client: { async getConnectionOrThrow() { return { type: 'db' }; } } };
  const check = createSqlYamlDagOperators([adapter]).SQLCheckOperator.create('check', {}, {});
  const invoke = () => check.invokeWithArguments(context, { conn_id: 'db', sql: 'select 1' });
  rows = [[1, true]];
  await invoke();
  for (const empty of [null, []]) {
    rows = empty;
    await assert.rejects(invoke(), /no rows/);
  }
  rows = [1];
  await assert.rejects(invoke(), /row arrays/);
});

test('deferrable SQL sensors poll and resume using their trigger event', async () => {
  let ready = false;
  const session = { async begin() {}, async commit() {}, async rollback() {},
    async firstCell() { return { found: true, value: ready }; } };
  const adapter = { connectionTypes: ['db'], dialect: 'sqlite', async withConnection(_, action) { return await action(session); } };
  const client = { async getConnectionOrThrow() { return { type: 'db' }; } };
  const operator = createSqlYamlDagOperators([adapter]).SqlSensor;
  const wait = operator.create('wait', {}, { deferrable: true, poke_interval: 0.001, timeout: 30 });
  const args = { conn_id: 'db', sql: 'select ready' };
  let deferred;
  const marker = new Error('deferred');
  const context = { client, taskId: 'wait', taskInstance: { startDate: new Date() },
    defer(specification) { deferred = specification; throw marker; } };
  await assert.rejects(wait.invokeWithArguments(context, args), (error) => error === marker);
  assert.equal(deferred.type, 'airflow_typescript.sql_sensor');
  ready = true;
  const trigger = operator.triggerFactories[deferred.type](deferred.args, client);
  const event = await trigger.run(new AbortController().signal);
  assert.deepEqual(event, { type: deferred.type, status: 'success' });
  assert.equal(await wait.invokeWithArguments({ ...context, triggerEvent: event }, args), true);
  await assert.rejects(wait.invokeWithArguments({ ...context, triggerEvent: {} }, args), /unexpected trigger event/);
});
