import assert from 'node:assert/strict';
import test from 'node:test';
import { AllowedKeyMapper, FixedKeyMapper, IdentityMapper, ProductMapper } from '../dist/index.js';

test('partition mappers expose consistent encoding and date behavior', () => {
  const date = new Date('2026-01-01T00:00:00Z');
  const identity = new IdentityMapper();
  const fixed = new FixedKeyMapper('all');
  const allowed = new AllowedKeyMapper(['one', 'two']);
  const product = new ProductMapper([identity, fixed], { separator: ':' });
  for (const mapper of [identity, fixed, allowed, product]) {
    assert.equal(mapper.decodeDownstream('one'), 'one');
    assert.equal(mapper.encodeUpstream('one'), 'one');
    assert.equal(mapper.toPartitionDate('one'), null);
    assert.deepEqual(mapper.carryPartitionDate(date), mapper === identity ? date : null);
    assert.throws(() => mapper.encodeUpstream(1));
  }
  assert.throws(() => new ProductMapper([]), /at least one/);
  assert.throws(() => new ProductMapper([identity], { maxDownstreamKeys: 0 }), /positive safe integer/);
});
