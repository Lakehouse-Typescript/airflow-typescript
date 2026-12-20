import assert from 'node:assert/strict';
import test from 'node:test';
import { collectAirflowPlugins, Param, ParamValidationError,
  registerAirflowPluginMacros } from '../dist/index.js';
import { getAirflowPluginMacros } from '../dist/airflow-plugin.js';
import { normalizeParams, resolveParamValues } from '../dist/params.js';

test('parameter definitions and overrides require valid JSON and schemas', () => {
  for (const value of [NaN, Infinity, -Infinity, undefined, 1n, () => 1, new Date()]) {
    assert.throws(() => new Param(value), /finite JSON numbers|JSON serializable/);
  }
  for (const schema of [null, [], 'integer']) {
    assert.throws(() => new Param(1, schema), /schema must be an object/i);
  }
  for (const params of [null, [], 1]) assert.throws(() => normalizeParams(params), /params.*object/);
  assert.throws(() => normalizeParams({ ' ': 1 }), /names must be/);
  assert.throws(() => normalizeParams({ ['x'.repeat(251)]: 1 }), /names must be/);
  assert.throws(() => normalizeParams({ count: new Param(0, { type: 'integer', minimum: 1 }) }), ParamValidationError);
  assert.throws(() => normalizeParams({ count: new Param(1, { type: 'invalid-type' }) }), /invalid JSON Schema/);
  const definitions = normalizeParams({ count: new Param(1, { type: 'integer', minimum: 1 }), tags: ['a'] });
  for (const overrides of [null, [], 'bad']) assert.throws(() => resolveParamValues(definitions, overrides), /configuration.*object/);
  assert.throws(() => resolveParamValues(definitions, { count: 0 }), ParamValidationError);
  assert.throws(() => resolveParamValues(definitions, { tags: [NaN] }), /finite JSON numbers/);
  const resolved = resolveParamValues(definitions, { count: 2 });
  assert.equal(resolved.count, 2);
  assert.deepEqual(resolved.tags, ['a']);
  assert.ok(Object.isFrozen(resolved.tags));
});

test('plugin registration preserves the previous registry when a definition is invalid', () => {
  const twice = (value) => value * 2;
  try {
    registerAirflowPluginMacros([{ name: 'reports', macros: { twice } }]);
    for (const invalid of [null, [null], [{ name: 'same' }, { name: 'same' }],
      [{ name: 'bad', macros: 42 }], [{ name: 'bad', macros: { value: 42 } }]]) {
      assert.throws(() => registerAirflowPluginMacros(invalid), TypeError);
      assert.equal(getAirflowPluginMacros().reports.twice(2), 4);
    }
    for (const plugin of [{ name: 'bad', macros: null }, { name: 'bad', macros: { ' ': twice } },
      { name: 'bad', listeners: 'listener' }, { name: 'bad', externalViews: [{}, null] }]) {
      assert.throws(() => collectAirflowPlugins([plugin]), TypeError);
    }
  } finally { registerAirflowPluginMacros([]); }
});
