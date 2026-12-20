import assert from 'node:assert/strict';
import test from 'node:test';
import { TaskGroupInput, TaskMappingExpression } from '../dist/index.js';
import { resolveGroupInputs, validateGroupInputs } from '../dist/mapped-group-input.js';

test('mapped group inputs validate ownership and return independent values', () => {
  const reference = new TaskGroupInput('group', 'value').toJSON();
  const inputs = { value: { items: [1] } };
  const nested = { items: [reference, { label: 'fixed' }] };
  validateGroupInputs(nested, 'group');
  const resolved = resolveGroupInputs(nested, 'group', inputs);
  assert.deepEqual(resolved, { items: [{ items: [1] }, { label: 'fixed' }] });
  resolved.items[0].items.push(2);
  assert.deepEqual(inputs.value.items, [1]);
  assert.throws(() => validateGroupInputs(nested, null), /does not belong/);
  assert.throws(() => validateGroupInputs(nested, 'other'), /does not belong/);
  assert.throws(() => resolveGroupInputs(nested, 'other', inputs), /does not belong/);
  assert.throws(() => resolveGroupInputs(nested, 'group', {}), /does not belong/);
});

test('mapping execution rejects invalid and unavailable transform paths', async () => {
  const expression = TaskMappingExpression.from([1]).map((value) => value * 2);
  const input = { kind: 'value', value: 1 };
  assert.equal(await expression.evaluate({ kind: 'map', path: [], input }), 2);
  await assert.rejects(expression.evaluate({ kind: 'map', path: [2], input }), /Invalid mapping transform path/);
  const restored = TaskMappingExpression.fromDefinition(expression.definition(), new Map());
  await assert.rejects(restored.evaluate({ kind: 'map', path: [], input }), /transform is unavailable/);
});
