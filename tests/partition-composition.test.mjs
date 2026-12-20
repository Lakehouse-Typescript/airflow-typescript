import assert from 'node:assert/strict';
import test from 'node:test';
import {
  AllowedKeyMapper, ChainMapper, DayWindow, FanOutMapper, FixedKeyMapper, HourWindow, IdentityMapper,
  MinimumCount, MonthWindow, ProductMapper, QuarterWindow, RollupMapper, SegmentWindow,
  StartOfDayMapper, StartOfHourMapper, StartOfMonthMapper, StartOfQuarterMapper, StartOfWeekMapper,
  StartOfYearMapper, WaitForAll, WeekWindow, YearWindow,
} from '../dist/index.js';
import { deserializePartitionMapper, serializePartitionMapper } from '../dist/partition-mappers/base.js';
import { deserializeWindow, serializeWindow } from '../dist/partition-mappers/windows.js';
import { deserializeWaitPolicy } from '../dist/partition-mappers/wait-policy.js';

const date = (value) => new Date(value + 'Z');

test('partition mapping validates dates and serializable definitions', () => {
  const mapper = new IdentityMapper();
  const invalid = new Date(NaN);
  assert.throws(() => mapper.mapPartitionKey('day', invalid), /partitionDate/);
  assert.throws(() => mapper.carryPartitionDate(invalid), /partitionDate/);
  assert.throws(() => serializePartitionMapper({ type: 'custom' }), /serializable definition/);
  assert.throws(() => serializeWindow({ type: 'custom', direction: 'forward' }), /windowType and serialize/);
  assert.throws(() => new MonthWindow().toUpstream(date('2024-01-01T00:00:00'), ''), /timezone/);
  assert.throws(() => new FanOutMapper({ upstreamMapper: mapper, window: { type: 'custom', toUpstream: () => [] } }),
    /requires downstreamMapper/);
});

test('calendar and fixed windows enumerate both directions and round-trip', () => {
  const cases = [
    [HourWindow, '2024-01-01T00:00:00', 60, '2024-01-01T00:59:00'],
    [DayWindow, '2024-01-01T00:00:00', 24, '2024-01-01T23:00:00'],
    [WeekWindow, '2024-01-01T00:00:00', 7, '2024-01-07T00:00:00'],
    [MonthWindow, '2024-02-01T00:00:00', 29, '2024-02-29T00:00:00'],
    [QuarterWindow, '2024-04-01T00:00:00', 3, '2024-06-01T00:00:00'],
    [YearWindow, '2024-01-01T00:00:00', 12, '2024-12-01T00:00:00'],
  ];
  for (const [Window, anchor, count, end] of cases) {
    const forward = new Window();
    const values = forward.toUpstream(date(anchor));
    assert.equal(values.length, count);
    assert.equal(values[0].toISOString(), date(anchor).toISOString());
    assert.equal(values.at(-1).toISOString(), date(end).toISOString());
    const backward = new Window({ direction: 'backward' });
    const previous = backward.toUpstream(date(anchor));
    assert.equal(previous.length, count);
    assert.equal(previous.at(-1).toISOString(), date(anchor).toISOString());
    assert.ok(previous[0] < previous.at(-1));
    assert.deepEqual(serializeWindow(deserializeWindow(serializeWindow(backward))), serializeWindow(backward));
    assert.throws(() => forward.toUpstream('invalid'), /Date/);
  }
  const march = new MonthWindow().toUpstream(date('2024-03-01T05:00:00'), 'America/New_York');
  assert.equal(march[0].toISOString(), '2024-03-01T05:00:00.000Z');
  assert.equal(march.at(-1).toISOString(), '2024-03-31T04:00:00.000Z');
  assert.throws(() => new MonthWindow().toUpstream(date('2024-02-02T00:00:00')), /day 1/);
  assert.throws(() => new QuarterWindow().toUpstream(date('2024-02-01T00:00:00')), /quarter/);
  assert.throws(() => new YearWindow().toUpstream(date('2024-04-01T00:00:00')), /year/);
  assert.throws(() => new MonthWindow().toUpstream(date('2024-02-01T00:00:00'), 'not/a-zone'), /timezone/);
  assert.throws(() => new DayWindow({ direction: 'sideways' }), /direction/);
  const segments = new SegmentWindow(['a', 'b', 'a']);
  assert.deepEqual(segments.toUpstream('all'), ['a', 'b']);
  assert.deepEqual(deserializeWindow(segments.toDefinition()).toDefinition(), segments.toDefinition());
  assert.throws(() => new SegmentWindow([]), /at least one/);
  assert.throws(() => new SegmentWindow(['']), /keys/);
});

test('calendar windows retain the date when local midnight is skipped', () => {
  const days = new MonthWindow().toUpstream(new Date('2018-11-01T03:00:00Z'), 'America/Sao_Paulo');
  assert.equal(days.length, 30);
  assert.deepEqual(days.slice(2, 5).map((day) => day.toISOString()), [
    '2018-11-03T03:00:00.000Z', '2018-11-04T03:00:00.000Z', '2018-11-05T02:00:00.000Z',
  ]);
});

test('rollups, fan-outs and wait policies retain partition identity', () => {
  const rollup = new RollupMapper({ upstreamMapper: new StartOfMonthMapper(), window: new MonthWindow(),
    waitPolicy: new MinimumCount(-2) });
  const keys = rollup.expectedUpstreamKeys('2024-02');
  assert.equal(keys.length, 29);
  assert.equal(keys[0], '2024-02-01T00:00:00');
  assert.equal(keys.at(-1), '2024-02-29T00:00:00');
  assert.equal(rollup.evaluateReadiness('2024-02', new Set(keys.slice(0, 27))).satisfied, true);
  assert.equal(rollup.evaluateReadiness('2024-02', new Set(keys.slice(0, 26))).satisfied, false);
  const mapped = rollup.mapPartitionKey('2024-02-20T15:00:00');
  assert.equal(mapped[0].partitionKey, '2024-02');
  assert.equal(mapped[0].partitionDate.toISOString(), '2024-02-01T00:00:00.000Z');
  const restored = deserializePartitionMapper(serializePartitionMapper(rollup));
  assert.deepEqual(restored.expectedUpstreamKeys('2024-02'), keys);
  const fanout = new FanOutMapper({ upstreamMapper: new StartOfMonthMapper(), window: new MonthWindow() });
  const days = fanout.toDownstream('2024-02-20T15:00:00');
  assert.equal(days.length, 29);
  assert.equal(days.at(-1), '2024-02-29');
  assert.equal(fanout.mapPartitionKey('2024-02-20T15:00:00')[0].partitionDate.toISOString(), '2024-02-01T00:00:00.000Z');
  assert.deepEqual(deserializePartitionMapper(fanout.toDefinition()).toDownstream('2024-02-20T15:00:00'), days);
  const hourly = new FanOutMapper({ upstreamMapper: new StartOfHourMapper(), window: new HourWindow(),
    downstreamMapper: new IdentityMapper() });
  assert.equal(hourly.toDownstream('2024-02-20T15:20:00').length, 60);
  const segment = new FanOutMapper({ upstreamMapper: new FixedKeyMapper('all'),
    window: new SegmentWindow(['a', 'b']), downstreamMapper: new IdentityMapper() });
  assert.deepEqual(segment.toDownstream('source'), ['a', 'b']);
  assert.throws(() => new FanOutMapper({ upstreamMapper: new StartOfMonthMapper(), window: new MonthWindow(),
    maxDownstreamKeys: 3 }).toDownstream('2024-02-20T15:00:00'), /maxDownstreamKeys/);
  assert.throws(() => new FanOutMapper({ upstreamMapper: new StartOfHourMapper(), window: new HourWindow() }),
    /downstreamMapper/);
  assert.throws(() => new RollupMapper({ upstreamMapper: new IdentityMapper(), window: new DayWindow() }), /expects/);
  assert.throws(() => rollup.mapPartitionKey('2024-02-20T15:00:00', new Date('invalid')), /partitionDate/);
  const all = new WaitForAll();
  assert.equal(all.evaluate(new Set(['a']), new Set(['a', 'b'])).satisfied, false);
  assert.equal(all.evaluate(new Set(['a', 'b']), new Set(['a', 'b'])).satisfied, true);
  assert.equal(new MinimumCount(3).evaluate(new Set(['a', 'unrelated']), new Set(['a', 'b'])).unreachable, true);
  assert.equal(new MinimumCount(-4).evaluate(new Set(), new Set(['a', 'b'])).satisfied, true);
  assert.deepEqual(deserializeWaitPolicy(all.toDefinition()).toDefinition(), all.toDefinition());
  assert.deepEqual(deserializeWaitPolicy(new MinimumCount(1).toDefinition()).toDefinition(), { type: 'minimum_count', count: 1 });
  assert.throws(() => new MinimumCount(0), /non-zero/);
});

test('chains, products and key restrictions compose and enforce limits', () => {
  const allowed = new AllowedKeyMapper(['a', 'b', 'a']);
  const fixed = new FixedKeyMapper('fixed');
  const chain = new ChainMapper([allowed, fixed]);
  assert.deepEqual(chain.toDownstream('a'), ['fixed']);
  assert.deepEqual(chain.mapPartitionKey('a', date('2024-01-01T00:00:00'))[0],
    { partitionKey: 'fixed', upstreamPartitionKeys: ['a'], partitionDate: null });
  assert.equal(chain.decodeDownstream('fixed'), 'fixed');
  assert.equal(chain.encodeUpstream('fixed'), 'fixed');
  assert.equal(chain.toPartitionDate('fixed'), null);
  const product = new ProductMapper([allowed, fixed], { separator: ':' });
  assert.deepEqual(product.toDownstream('a:b'), ['a:fixed']);
  assert.deepEqual(product.mapPartitionKey('a:b')[0], { partitionKey: 'a:fixed', upstreamPartitionKeys: ['a:b'], partitionDate: null });
  for (const mapper of [chain, product, allowed, fixed]) {
    assert.deepEqual(serializePartitionMapper(deserializePartitionMapper(serializePartitionMapper(mapper))),
      serializePartitionMapper(mapper));
  }
  assert.throws(() => allowed.toDownstream('c'), /allow-list/);
  assert.throws(() => fixed.encodeUpstream(5), /string/);
  assert.throws(() => product.encodeUpstream(5), /string/);
  assert.throws(() => product.toDownstream('a'), /segments/);
  assert.throws(() => new ProductMapper([fixed], { separator: '' }), /separator/);
  assert.throws(() => new ChainMapper([]), /at least one/);
  const fan = { type: 'fan', mapPartitionKey: () => [], toDownstream: () => ['a', 'b'] };
  assert.throws(() => new ChainMapper([fan], { maxDownstreamKeys: 1 }).toDownstream('x'), /maxDownstreamKeys/);
  assert.throws(() => new ProductMapper([fan, fan], { maxDownstreamKeys: 2 }).toDownstream('x|y'), /maxDownstreamKeys/);
});

test('temporal mapping handles boundaries, formats and invalid dates', () => {
  const cases = [
    [StartOfHourMapper, '2021-01-01T12'], [StartOfDayMapper, '2021-01-01'],
    [StartOfWeekMapper, '2020-12-28 (W53)'], [StartOfMonthMapper, '2021-01'],
    [StartOfQuarterMapper, '2021-Q1'], [StartOfYearMapper, '2021'],
  ];
  for (const [Mapper, expected] of cases) {
    const mapper = new Mapper();
    assert.equal(mapper.toDownstream('2021-01-01T12:34:56'), expected);
    assert.deepEqual(serializePartitionMapper(deserializePartitionMapper(mapper.toDefinition())), mapper.toDefinition());
    assert.ok(mapper.toPartitionDate(expected) instanceof Date);
    assert.equal(typeof mapper.encodeUpstream(date('2021-01-01T12:34:56')), 'string');
  }
  const format = new StartOfDayMapper({ inputFormat: '%Y-%m-%d %H:%M:%S.%f%z',
    outputFormat: '%G-W%V-%u %a %A %b %B %j %U %W %w %p %I %k %l %e %z %Z %s %% %F %T %R %D {quarter}' });
  const formatted = format.toDownstream('2024-02-29 12:34:56.123456+0000');
  assert.match(formatted, /^2024-W09-4 Thu Thursday Feb February 060/);
  assert.match(formatted, /2024-02-29 00:00:00/);
  for (const [inputFormat, value] of [
    ['%G-W%V-%u', '2020-W53-5'], ['%Y-%j', '2024-060'], ['%d %B %y %I:%M %p', '29 February 24 12:30 PM'],
    ['%F %T %z', '2024-02-29 12:34:56 +0530'], ['%s', '1709164800'], ['%Y-Q{quarter}', '2024-Q2'],
    ['%Y-%m-%d %Z', '2024-02-29 UTC'],
  ]) {
    assert.equal(typeof new StartOfDayMapper({ inputFormat }).toDownstream(value), 'string');
  }
  const zoned = new StartOfDayMapper({ timezone: 'America/New_York' });
  assert.equal(zoned.toDownstream('2024-03-10T03:30:00'), '2024-03-10');
  assert.equal(zoned.toPartitionDate('2024-03-10').toISOString(), '2024-03-10T05:00:00.000Z');
  assert.throws(() => new StartOfDayMapper({ timezone: 'invalid' }), /timezone/);
  assert.throws(() => new StartOfDayMapper({ inputFormat: '%q' }), /format directive/);
  assert.throws(() => new StartOfDayMapper().toDownstream('2024-02-30T00:00:00'), /invalid date/);
  assert.throws(() => new StartOfDayMapper({ inputFormat: '%G-W%V-%u' }).toDownstream('2021-W53-1'), /does not exist/);
  assert.throws(() => new StartOfDayMapper({ inputFormat: '%Y-%j' }).toDownstream('2023-366'), /day of year/);
  assert.throws(() => new StartOfDayMapper({ inputFormat: '%Y-Q{quarter}' }).toDownstream('2024-Q5'), /quarter/);
});
