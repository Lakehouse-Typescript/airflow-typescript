import assert from 'node:assert/strict';
import test from 'node:test';
import { bindSqlParameters } from '../dist/sql-statements.js';
import { createSqlYamlCheckOperators } from '../dist/sql-yaml-checks.js';

test('SQL checks report invalid bounds, missing results and branch values', async () => {
  let row;
  const checks = createSqlYamlCheckOperators(async (_context, args) =>
    typeof row === 'function' ? row(args) : row, (value) => Boolean(value));
  const context = { logicalDate: new Date('2024-02-29T12:00:00Z') };
  const invoke = (operator, settings, args = {}, ctx = context) => checks[operator].create('check', {}, settings)
    .invokeWithArguments(ctx, { sql: 'select value', conn_id: 'db', ...args });

  row = [{ value: 2 }];
  await invoke('SQLCheckOperator', { retry_on_failure: false });
  row = [{ value: 0 }];
  await assert.rejects(invoke('SQLCheckOperator', { retry_on_failure: false }), { name: 'TaskFailedError' });
  await assert.rejects(invoke('SQLThresholdCheckOperator', {}, { min_threshold: '', max_threshold: 3 }), /number or a SQL query/);
  row = (args) => args.sql === 'select value' ? [{ value: 2 }] : null;
  await assert.rejects(invoke('SQLThresholdCheckOperator', {}, { min_threshold: 'select min', max_threshold: 3 }), /failed/);

  const table = { checks: { positive: { check_statement: 'value > 0' } } };
  row = [{ value: 'off' }];
  await assert.rejects(invoke('SQLTableCheckOperator', table, { table: 'items' }), /positive/);
  row = [{ value: 'unknown' }];
  await assert.rejects(invoke('SQLTableCheckOperator', table, { table: 'items' }), /invalid boolean/);
  row = null;
  await assert.rejects(invoke('SQLTableCheckOperator', table, { table: 'items' }), /no results/);
  assert.throws(() => checks.SQLTableCheckOperator.create('check', {}, {
    checks: { bad: { check_statement: 'value > 0', partition_clause: 'id > 0; select 1' } },
  }), /single SQL expression/);

  const branch = { follow_task_ids_if_true: 'yes', follow_task_ids_if_false: ['no'] };
  for (const [cell, expected] of [[{ value: 'off' }, ['no']], [{ value: 1n }, 'yes'],
    [{ value: '42', numericText: true, integerText: true }, 'yes']]) {
    row = [cell];
    assert.deepEqual(await invoke('BranchSQLOperator', {}, branch), expected);
  }
  row = [{ value: '1.2', numericText: true }];
  await assert.rejects(invoke('BranchSQLOperator', {}, branch), /boolean, integer/);
  for (const value of [null, {}, 1.5, NaN]) {
    row = [{ value }];
    await assert.rejects(invoke('BranchSQLOperator', {}, branch), /boolean, integer/);
  }
  row = [];
  await assert.rejects(invoke('BranchSQLOperator', {}, branch), /no rows/);
  await assert.rejects(invoke('BranchSQLOperator', {}, { ...branch, follow_task_ids_if_true: [''] }), /targets/);
});

test('SQL column and interval checks handle boundaries and missing data', async () => {
  let row;
  const checks = createSqlYamlCheckOperators(async (_context, args) =>
    typeof row === 'function' ? row(args) : row, (value) => Boolean(value));
  const context = { logicalDate: new Date('2024-02-29T12:00:00Z') };
  const invoke = (operator, settings, args, ctx = context) => checks[operator].create('check', {}, settings)
    .invokeWithArguments(ctx, { sql: 'select value', conn_id: 'db', ...args });
  const column = { column_mapping: { value: {
    null_check: { equal_to: 0 }, unique_check: { equal_to: 0 }, distinct_check: { geq_to: 1 },
    min: { greater_than: 0, leq_to: 3 }, max: { equal_to: 10, tolerance: 0.1 },
  } } };
  row = [{ value: null }, { value: 0 }, { value: '2', numericText: true }, { value: 2 }, { value: 11 }];
  await invoke('SQLColumnCheckOperator', column, { table: 'items' });
  row = [{ value: 0 }, { value: 0 }, { value: 2 }, { value: 0 }, { value: 10 }];
  await assert.rejects(invoke('SQLColumnCheckOperator', column, { table: 'items' }), /value.min/);
  row = [{ value: new Date('2024-02-29T00:00:00Z') }];
  await invoke('SQLColumnCheckOperator', { column_mapping: { day: { min: { equal_to: '2024-02-29' } } } },
    { table: 'items' });
  for (const bounds of [{}, { equal_to: 1, geq_to: 1 }, { greater_than: 1, geq_to: 1 },
    { greater_than: 1, leq_to: 1 }, { equal_to: 1, tolerance: -1 }, { equal_to: 'day', tolerance: 0.1 }]) {
    assert.throws(() => checks.SQLColumnCheckOperator.create('check', {}, { column_mapping: { value: { min: bounds } } }));
  }

  const interval = { metrics_thresholds: { count: 0.2 }, ratio_formula: 'relative_diff', ignore_zero: false };
  row = (args) => [{ value: args.parameters[0] === '2024-02-22' ? 100 : 110 }];
  await invoke('SQLIntervalCheckOperator', interval, { table: 'items' });
  row = (args) => [{ value: args.parameters[0] === '2024-02-22' ? 0 : 1 }];
  await assert.rejects(invoke('SQLIntervalCheckOperator', interval, { table: 'items' }), /failed/);
  row = null;
  await assert.rejects(invoke('SQLIntervalCheckOperator', interval, { table: 'items' }), /no matching rows/);
  await assert.rejects(invoke('SQLIntervalCheckOperator', interval, { table: 'items' }, {}), /logical date/);
  assert.throws(() => checks.SQLIntervalCheckOperator.create('check', {}, { metrics_thresholds: { count: NaN } }), /finite/);
  assert.throws(() => checks.SQLIntervalCheckOperator.create('check', {}, { metrics_thresholds: { count: 2 }, days_back: 0.5 }), /integer/);
});

test('SQL column checks compare database dates and null values', async () => {
  let row;
  const checks = createSqlYamlCheckOperators(async () => row, Boolean);
  const invoke = (bounds, acceptNone = false) => checks.SQLColumnCheckOperator.create('check', {}, {
    accept_none: acceptNone, column_mapping: { value: { min: bounds } },
  }).invokeWithArguments({}, { table: 'items', conn_id: 'db' });
  row = [{ value: new Date('2026-01-02T00:00:00Z') }];
  await invoke({ geq_to: new Date('2026-01-01T00:00:00Z'), leq_to: new Date('2026-01-03T00:00:00Z') });
  await assert.rejects(invoke({ greater_than: new Date('2026-01-02T00:00:00Z') }), /failed/);
  row = [{ value: null }];
  await invoke({ equal_to: null });
  await assert.rejects(invoke({ equal_to: 0 }), /failed/);
});

test('SQL bindings ignore unused named parameters on remote databases', () => {
  for (const dialect of ['postgres', 'mysql']) {
    assert.deepEqual(bindSqlParameters('select 1', { unused: 2 }, dialect), { sql: 'select 1', parameters: null });
  }
  assert.deepEqual(bindSqlParameters('select 1', { unused: 2 }, 'sqlite'),
    { sql: 'select 1', parameters: { unused: 2 } });
});
