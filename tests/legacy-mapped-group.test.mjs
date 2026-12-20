import assert from 'node:assert/strict';
import test from 'node:test';
import { DAG, mappedTaskGroup, task } from '../dist/index.js';
import { deserializeDAGDefinition } from '../dist/dag-serialization.js';

test('legacy mapped groups recover argument names from their inputs', () => {
  const source = task('source', () => ['a', 'b']);
  const group = mappedTaskGroup('files', { name: source.output, format: ['csv'] }, ({ name, format }) =>
    task('work', () => null).partial({ name, format }));
  const definition = structuredClone(new DAG({ dagId: 'legacy_group', tasks: [source, group] }).toDefinition());
  const original = definition.taskGroups[0];
  delete original.mappingInputNames;

  const restored = deserializeDAGDefinition(definition).toDefinition();
  assert.deepEqual(restored.taskGroups[0].mappingInputNames, ['name', 'format']);
  assert.deepEqual(restored.taskGroups[0].mappingInputs, original.mappingInputs);
});
