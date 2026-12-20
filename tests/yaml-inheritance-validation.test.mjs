import assert from 'node:assert/strict';
import test from 'node:test';
import { LocalExecutor, parseYamlDags, registerYamlDagTaskHandler } from '../dist/index.js';

test('YAML templates merge multiple parents in order', async () => {
  registerYamlDagTaskHandler('parent_templates', 'work', (_, args) => args);
  const [dag] = parseYamlDags('/tmp/parents.yaml', `
$schema: https://airflow.apache.org/schemas/dag/2026-10-30.json
dag_id: parent_templates
templates:
  first:
    run: { region: west, color: blue }
  second:
    run: { color: green, count: 2 }
tasks:
  - id: work
    extends: [first, second]
    run: { count: 3 }
`);
  const result = await new LocalExecutor().run(dag);
  assert.equal(result.dagRun.state, 'success');
  assert.deepEqual(result.taskInstances[0].result, { region: 'west', color: 'green', count: 3 });
});

test('YAML values must contain finite numbers', () => {
  for (const value of ['.nan', '.inf', '-.inf']) {
    assert.throws(() => parseYamlDags('/tmp/nonfinite.yaml', 'value: ' + value), /JSON-compatible/);
  }
});
