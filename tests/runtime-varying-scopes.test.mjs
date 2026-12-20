import assert from 'node:assert/strict';
import test from 'node:test';
import { getRuntimeVaryingValueMessage as check } from '../dist/runtime-varying-checker.js';

test('runtime value diagnostics follow expressions and restore loop bindings', () => {
  const source = [
    'const id = Math.random();',
    'for (const id of [Date.now()]) { new DAG({ dagId: id }); }',
    'new DAG({ dagId: id });',
    'const label = tag`value_${process.hrtime.bigint()}`;',
    'task(label, () => 1);',
    "new DAG({ dagId: require('node:crypto')['randomUUID']() });",
    'const value = { ...{ id } };',
    'new DAG({ dagId: value?.id });',
  ].join('\n');
  const message = check(source, 'warning');
  for (const [line, value] of [[2, 'Date.now()'], [3, 'Math.random()'], [5, 'process.hrtime.bigint()'],
    [6, "require('node:crypto')['randomUUID']()"], [8, 'Math.random()']]) {
    assert.match(message, new RegExp('Line ' + line + ':'));
    assert.ok(message.includes('Runtime-varying value: ' + value));
  }
  assert.equal(check('const id = "stable"; new DAG({ dagId: id });', 'warning'), null);
});

test('runtime value bindings are restored after visiting a function', () => {
  const message = check([
    'const id = Math.random();',
    'function example() { const id = "stable"; new DAG({ dagId: id }); }',
    'new DAG({ dagId: id });',
  ].join('\n'), 'warning');
  assert.match(message, /Line 3:/);
  assert.doesNotMatch(message, /Line 2:/);
  assert.match(message, /Math\.random\(\)/);
});
