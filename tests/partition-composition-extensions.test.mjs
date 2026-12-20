import assert from 'node:assert/strict';
import test from 'node:test';
import {
  AllowedKeyMapper, ChainMapper, DayWindow, FanOutMapper, FixedKeyMapper, HourWindow, IdentityMapper,
  QuarterWindow, RollupMapper, SegmentWindow, StartOfDayMapper, StartOfMonthMapper,
} from '../dist/index.js';
import { deserializeWindow, serializeWindow } from '../dist/partition-mappers/windows.js';

test('segment windows retain their keys and direction when serialized', () => {
  const window = new SegmentWindow(['east', 'west', 'east']);
  const definition = serializeWindow(window);
  assert.deepEqual(definition, { type: 'segment', direction: 'forward', keys: ['east', 'west'] });
  const restored = deserializeWindow(definition);
  assert.deepEqual(restored.toUpstream('all'), ['east', 'west']);
  assert.deepEqual(restored.toDefinition(), definition);
});

test('composite mappers support extension methods and fallback mappings', () => {
  const segments = new SegmentWindow(['a', 'b']);
  const fallback = {
    type: 'fallback', expectedDecodedType: 'string',
    mapPartitionKey: (key) => [{ partitionKey: key, upstreamPartitionKeys: [key], partitionDate: null }],
    decodeDownstream: (key) => key,
    encodeUpstream: (key) => key,
  };
  const rollup = new RollupMapper({ upstreamMapper: fallback, window: segments });
  assert.deepEqual(rollup.toDownstream('all'), ['all']);
  assert.deepEqual(rollup.expectedUpstreamKeys('all'), ['a', 'b']);
  assert.equal(rollup.encodeUpstream('a'), 'a');
  assert.equal(rollup.toPartitionDate('all'), null);
  const fan = new FanOutMapper({ upstreamMapper: new FixedKeyMapper('all'), window: segments,
    downstreamMapper: fallback });
  assert.deepEqual(fan.toDownstream('source'), ['a', 'b']);
  assert.equal(fan.decodeDownstream('a'), 'a');
  assert.equal(fan.encodeUpstream('all'), 'all');
  assert.equal(fan.toPartitionDate('a'), null);
  assert.equal(fan.carryPartitionDate(null), null);
  const chain = new ChainMapper([fallback]);
  assert.deepEqual(chain.toDownstream('a'), ['a']);
  assert.equal(chain.carryPartitionDate(null), null);
  const allowed = new AllowedKeyMapper(['a', 'b']);
  assert.equal(allowed.decodeDownstream('a'), 'a');
  assert.equal(allowed.encodeUpstream('b'), 'b');
  assert.equal(allowed.toPartitionDate('a'), null);
  assert.equal(allowed.carryPartitionDate(null), null);
  assert.equal(allowed.mapPartitionKey('a')[0].partitionKey, 'a');
  assert.equal(new FixedKeyMapper('all').mapPartitionKey('a')[0].partitionKey, 'all');
});

test('composite mappers validate extension contracts and limits', () => {
  const identity = new IdentityMapper();
  const segment = new SegmentWindow(['a']);
  const incomplete = { type: 'incomplete', expectedDecodedType: 'string', mapPartitionKey: () => [] };
  const multiple = { ...incomplete, toDownstream: () => ['a', 'b'] };
  assert.throws(() => new RollupMapper(null), /options/);
  assert.throws(() => new RollupMapper({ upstreamMapper: identity, window: {} }), /window/);
  assert.throws(() => new RollupMapper({ upstreamMapper: {}, window: segment }), /mapPartitionKey/);
  assert.throws(() => new RollupMapper({ upstreamMapper: incomplete, window: segment }).decodeDownstream('a'), /decodeDownstream/);
  assert.throws(() => new FanOutMapper(null), /options/);
  assert.throws(() => new FanOutMapper({ upstreamMapper: identity, window: {} }), /window/);
  assert.throws(() => new FanOutMapper({ upstreamMapper: identity, window: segment }), /downstreamMapper/);
  assert.throws(() => new FanOutMapper({ upstreamMapper: identity, window: new HourWindow() }), /downstreamMapper/);
  assert.throws(() => new FanOutMapper({ upstreamMapper: identity, window: segment,
    downstreamMapper: identity, maxDownstreamKeys: 0 }), /maxDownstreamKeys/);
  assert.throws(() => new FanOutMapper({ upstreamMapper: multiple, window: segment,
    downstreamMapper: identity }).toDownstream('all'), /exactly one/);
  assert.throws(() => new FanOutMapper({ upstreamMapper: incomplete, window: segment,
    downstreamMapper: identity }).toDownstream('all'), /exactly one/);
  assert.throws(() => new FanOutMapper({ upstreamMapper: { ...incomplete, toDownstream: (key) => key },
    window: segment, downstreamMapper: identity }).toDownstream('all'), /decodeDownstream/);
  const unformattable = { ...incomplete, toDownstream: () => ['a', 'b'] };
  assert.throws(() => new FanOutMapper({ upstreamMapper: new FixedKeyMapper('all'), window: segment,
    downstreamMapper: unformattable }).toDownstream('source'), /cannot format/);
  assert.throws(() => new ChainMapper([incomplete]).encodeUpstream('a'), /encodeUpstream/);
  assert.throws(() => new ChainMapper([identity], { maxDownstreamKeys: -1 }), /maxDownstreamKeys/);
  assert.throws(() => new AllowedKeyMapper([]), /at least one/);
  assert.throws(() => new AllowedKeyMapper(['a']).encodeUpstream(1), /string/);
  assert.ok(new FanOutMapper({ upstreamMapper: new StartOfDayMapper(), window: new DayWindow() }).downstreamMapper);
  assert.ok(new FanOutMapper({ upstreamMapper: new StartOfMonthMapper(), window: new QuarterWindow() }).downstreamMapper);
});
