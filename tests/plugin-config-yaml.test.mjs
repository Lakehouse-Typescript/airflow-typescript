import assert from 'node:assert/strict';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import {
  collectAirflowPlugins, loadAirflowPluginsFromConfig, LocalExecutor, parseYamlDags,
  registerAirflowPluginMacros, registerYamlDagOperator, Task,
} from '../dist/index.js';

test('provider configuration registers YAML operators and task handlers', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airflow-yaml-plugin-'));
  try {
    const config = join(directory, 'provider.mjs');
    await writeFile(config, `
      import { Task } from ${JSON.stringify(new URL('../dist/index.js', import.meta.url).href)};
      export const airflowPlugins = [{ name: 'reports', macros: { twice: value => value * 2 } }];
      export const yamlDagOperators = {
        ReportOperator: {
          templateFields: ['value'], requiredFields: ['value'],
          create(id, options) { return new Task(id, (_, args) => args.value, options); }
        }
      };
      export const yamlDagTaskHandlers = { plugin_report: { calculate: (_, args) => args.value * 2 } };
    `);
    await loadAirflowPluginsFromConfig(config);
    const [dag] = parseYamlDags(join(directory, 'dag.yaml'), JSON.stringify({
      $schema: 'https://airflow.apache.org/schemas/dag/2026-10-30.json', dag_id: 'plugin_report',
      tasks: [
        { id: 'calculate', run: { value: 21 } },
        { id: 'report', uses: 'ReportOperator', with: { value: { $t: '{{ macros.reports.twice(21) }}' } } },
      ],
    }));
    const result = await new LocalExecutor().run(dag);
    assert.equal(result.dagRun.state, 'success', JSON.stringify(result.taskInstances));
    assert.equal(result.taskInstances.find((item) => item.taskId === 'calculate').result, 42);
    assert.equal(result.taskInstances.find((item) => item.taskId === 'report').result, '42');
  } finally {
    registerAirflowPluginMacros([]);
    await rm(directory, { recursive: true, force: true });
  }
});

test('plugin descriptions validate lists, descriptors and import errors', () => {
  assert.throws(() => collectAirflowPlugins([], {}), /import errors must be provided as an array/);
  assert.throws(() => collectAirflowPlugins([null]), /definitions must be objects/);
  assert.throws(() => collectAirflowPlugins([], [null]), /import errors must be objects/);
  assert.throws(() => collectAirflowPlugins([{ name: 'report', listeners: 'listener' }]), /listeners must be an array/);
  assert.throws(() => collectAirflowPlugins([{ name: 'report', externalViews: {} }]), /externalViews must be an array/);
  assert.throws(() => collectAirflowPlugins([{ name: 'report', externalViews: [null] }]), /externalViews\[0\] must be an object/);
  assert.throws(() => collectAirflowPlugins([{ name: 'report', externalViews: [{ toJSON() { return null; } }] }]),
    /externalViews\[0\] must be JSON serializable/);
});

test('YAML operator arguments validate templates and factory results', () => {
  registerYamlDagOperator('ValidationOperator', { templateFields: [], argumentNames: { alias: 'value' },
    create(id, options) { return new Task(id, () => 1, options); } });
  registerYamlDagOperator('InvalidFactoryOperator', { templateFields: [], create() { return new Task('other', () => 1); } });
  const parse = (task) => parseYamlDags('/tmp/validation.yaml', JSON.stringify({
    $schema: 'https://airflow.apache.org/schemas/dag/2026-10-30.json', dag_id: 'validation', tasks: [task],
  }));
  assert.throws(() => parse({ id: 'work', extends: 3 }), /extends must be a template name/);
  assert.throws(() => parse({ id: 'work', uses: 'ValidationOperator', with: { value: { $t: '{{ ds }}' } } }),
    /only available on template field/);
  assert.throws(() => parse({ id: 'work', uses: 'ValidationOperator', with: { alias: 1, value: 2 } }),
    /Duplicate operator argument/);
  assert.throws(() => parse({ id: 'work', uses: 'InvalidFactoryOperator' }), /factory must return an unbound Task/);
});
