import assert from 'node:assert/strict';
import test from 'node:test';
import { StartOfDayMapper, StartOfHourMapper } from '../dist/index.js';

test('temporal partitions resolve daylight-saving gaps and repeated hours', () => {
  const hourly = new StartOfHourMapper({
    timezone: 'Europe/Berlin', outputFormat: '%F %T%z',
  });
  for (const [input, key, instant] of [
    ['2024-03-31T02:30:00', '2024-03-31 03:00:00+0200', '2024-03-31T01:00:00.000Z'],
    ['2024-10-27T02:30:00', '2024-10-27 02:00:00+0100', '2024-10-27T01:00:00.000Z'],
  ]) {
    const [mapping] = hourly.mapPartitionKey(input);
    assert.equal(mapping.partitionKey, key);
    assert.equal(mapping.partitionDate.toISOString(), instant);
  }
  const daily = new StartOfDayMapper({ timezone: 'America/Sao_Paulo' });
  const [mapping] = daily.mapPartitionKey('2018-11-04T12:00:00');
  assert.equal(mapping.partitionKey, '2018-11-04');
  assert.equal(mapping.partitionDate.toISOString(), '2018-11-04T03:00:00.000Z');
});

test('temporal partitions validate numeric UTC offsets', () => {
  const mapper = new StartOfDayMapper({ inputFormat: '%F %T%z' });
  assert.equal(mapper.toDownstream('2026-01-01 00:00:00Z'), '2026-01-01');
  for (const offset of ['+2400', '-0060', '+000060']) {
    assert.throws(() => mapper.toDownstream('2026-01-01 00:00:00' + offset), /Invalid UTC offset/);
  }
});

test('temporal partition formats remain usable across many configurations', () => {
  for (let index = 0; index < 520; index++) {
    const mapper = new StartOfDayMapper({ inputFormat: '%Y-%m-%d|' + index });
    assert.equal(mapper.toDownstream('2026-01-02|' + index), '2026-01-02');
  }
  const first = new StartOfDayMapper({ inputFormat: '%Y-%m-%d|0' });
  assert.equal(first.toDownstream('2026-01-03|0'), '2026-01-03');
});
