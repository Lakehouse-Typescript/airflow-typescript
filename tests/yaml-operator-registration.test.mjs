import assert from 'node:assert/strict';
import test from 'node:test';
import { LocalExecutor, parseYamlDags, registerYamlDagOperator, registerYamlDagTaskHandler, Task } from '../dist/index.js';
import { getYamlDagOperator, getYamlDagTaskHandler } from '../dist/yaml-dag-registry.js';

test('YAML operators and handlers validate registrations and preserve existing definitions', () => {
  const create = (id, options) => new Task(id, () => 'ok', options);
  const operator = { templateFields: ['value'], requiredFields: ['value'], argumentNames: { value: 'input' },
    triggerFactories: { 'example.yaml': () => ({ async run() { return true; } }) }, create };
  for (const invalid of [null, {}, { ...operator, templateFields: ['value', 'value'] },
    { ...operator, requiredFields: [null] }, { ...operator, argumentNames: { value: '' } }]) {
    assert.throws(() => registerYamlDagOperator('Example', invalid), /requires/);
  }
  assert.throws(() => registerYamlDagOperator(' ', operator), /requires/);
  assert.throws(() => registerYamlDagOperator('BadFactories', { ...operator, triggerFactories: [] }), /triggerFactories/);
  assert.throws(() => registerYamlDagOperator('BadFactory', { ...operator, triggerFactories: { 'example.bad': null } }), /factory/);
  registerYamlDagOperator('ExampleRegistered', operator);
  registerYamlDagOperator('ExampleRegistered', operator);
  assert.equal(getYamlDagOperator('ExampleRegistered'), operator);
  assert.throws(() => registerYamlDagOperator('ExampleRegistered', { ...operator }), /already registered/);
  assert.throws(() => registerYamlDagOperator('Other', { ...operator, triggerFactories: { 'example.yaml': () => ({}) } }),
    /one factory/);
  assert.throws(() => getYamlDagOperator('missing'), /not registered/);
  const handler = () => 'handled';
  assert.throws(() => registerYamlDagTaskHandler('dag', '', handler), /requires/);
  registerYamlDagTaskHandler('dag', 'task', handler);
  registerYamlDagTaskHandler('dag', 'task', handler);
  assert.equal(getYamlDagTaskHandler('dag', 'task'), handler);
  assert.throws(() => registerYamlDagTaskHandler('dag', 'task', () => 1), /already registered/);
  assert.throws(() => getYamlDagTaskHandler('dag', 'missing'), /not registered/);
});

test('YAML Bash operators apply execution and sensor options', async () => {
  const [dag] = parseYamlDags('/tmp/bash.yaml', JSON.stringify({
    $schema: 'https://airflow.apache.org/schemas/dag/2026-10-30.json', dag_id: 'yaml_bash_options', tasks: [
      { id: 'shell', uses: 'BashOperator', with: { bash_command: 'printf "$VALUE"', env: { VALUE: 'ready' },
        append_env: true, output_encoding: 'utf8', skip_on_exit_code: 99 } },
      { id: 'sensor', uses: 'BashSensor', with: { bash_command: 'exit 0', output_encoding: 'utf8', retry_exit_code: 1,
        poke_interval: '0.01s', timeout: '2s', mode: 'poke', soft_fail: false, silent_fail: false, never_fail: false,
        exponential_backoff: false, max_wait: '1s' } },
    ],
  }));
  const result = await new LocalExecutor().run(dag);
  assert.equal(result.dagRun.state, 'success', JSON.stringify(result.taskInstances));
  assert.equal(result.taskInstances.find((item) => item.taskId === 'shell').result, 'ready');
  assert.equal(result.taskInstances.find((item) => item.taskId === 'sensor').state, 'success');
});
