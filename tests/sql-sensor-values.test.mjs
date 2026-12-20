import assert from 'node:assert/strict';
import test from 'node:test';
import { createSqlYamlDagOperators } from '../dist/sql-yaml-operator.js';

test('SQL sensors interpret database cell types and validate deferred configuration', async () => {
  let cell;
  const session = { async begin() {}, async commit() {}, async rollback() {},
    async execute() { return []; }, async firstCell() { return cell; } };
  const adapter = { connectionTypes: ['example'], dialect: 'sqlite',
    async withConnection(_options, action) { return await action(session); } };
  const context = { client: { async getConnectionOrThrow() { return { type: 'example' }; } } };
  const operator = createSqlYamlDagOperators([adapter]).SqlSensor;
  const sensor = operator.create('wait', {}, { deferrable: false });
  const poke = (sql = 'select value') => sensor.invokeWithArguments(context, { conn_id: 'db', sql });
  const cases = [
    [null, false], [false, false], [true, true], [0, false], [-2, true], [0n, false], [3n, true],
    ['', false], ['0', true], [[], false], [[0], true], [Buffer.alloc(0), false], [Buffer.from('x'), true],
    [{}, false], [{ value: 0 }, true], [new Date(0), true],
  ];
  for (const [value, expected] of cases) {
    cell = { found: true, value };
    assert.equal(await poke(), expected, String(value));
  }
  cell = { found: true, value: '-0.000e+2', numericText: true };
  assert.equal(await poke(), false);
  cell = { found: true, value: '0.01', numericText: true };
  assert.equal(await poke(), true);
  await assert.rejects(poke(['select 1']), /sql must be a string/);

  const factory = operator.triggerFactories['airflow_typescript.sql_sensor'];
  const args = { arguments: { conn_id: 'db', sql: 'select value' }, configuration: { failOnEmpty: 'invalid' },
    pokeIntervalMs: 1 };
  await assert.rejects(factory(args, context.client).run(new AbortController().signal), /configuration/);
  cell = { found: true, value: true };
  const trigger = factory({ ...args, configuration: { failOnEmpty: false } }, context.client);
  assert.deepEqual(await trigger.run(new AbortController().signal),
    { type: 'airflow_typescript.sql_sensor', status: 'success' });
});
