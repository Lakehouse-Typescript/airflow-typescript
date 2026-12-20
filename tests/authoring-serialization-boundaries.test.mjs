import assert from 'node:assert/strict';
import test from 'node:test';
import { DAG, Label, parseYamlDags, task, taskGroup } from '../dist/index.js';

test('labeled references cannot be used as tasks', () => {
  assert.throws(() => Label.of(42), /takes a string/);
  const first = task('first', () => 1);
  const second = task('second', () => 2);
  const label = Label.of('ready');
  assert.throws(() => label.on(null), /task or task group/);
  const reference = label.on(first, first, second);
  for (const direction of ['before', 'after']) {
    assert.throws(() => reference[direction](first), /only be passed to before\(\), after\(\), or dependsOn\(\)/);
  }
  const group = taskGroup('group', () => task('work', () => 3));
  const last = task('last', () => 4).dependsOn(reference);
  const dag = new DAG({ dagId: 'labels', tasks: [first, second, group, last] });
  assert.equal(dag.toDefinition().edgeInfo.first.last.label, 'ready');
  assert.equal(dag.toDefinition().edgeInfo.second.last.label, 'ready');
});

test('YAML timestamps stay strings in DAG parameters', () => {
  const source = `
$schema: https://airflow.apache.org/schemas/dag/2026-10-30.json
dag_id: timestamp_values
params:
  day: 2024-02-29
  instant: 2024-02-29T12:34:56Z
tasks:
  - id: work
    uses: EmptyOperator
`;
  const [dag] = parseYamlDags('/tmp/timestamp.yaml', source);
  assert.equal(dag.params.day, '2024-02-29');
  assert.equal(dag.params.instant, '2024-02-29T12:34:56Z');
});
