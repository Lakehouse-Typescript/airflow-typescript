import assert from 'node:assert/strict';
import test from 'node:test';
import { asset, task } from '../dist/index.js';

test('asset extras and task arguments require a JSON representation', () => {
  const value = { toJSON() { return undefined; } };
  assert.throws(() => asset('test://orders', { extra: value }), /Asset extra must contain JSON serializable values/);
  assert.throws(() => task('work', () => 1).partial(value), /partial arguments must contain JSON serializable values/);
});
