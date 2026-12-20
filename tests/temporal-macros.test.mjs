import assert from 'node:assert/strict';
import test from 'node:test';
import {
  StartOfHourMapper, StartOfDayMapper, StartOfWeekMapper, StartOfMonthMapper,
  StartOfQuarterMapper, StartOfYearMapper, deserializeTemporalPartitionMapper,
} from '../dist/partition-mappers/temporal.js';
import { createAirflowMacros } from '../dist/template-macros.js';

test('temporal mappers normalize, serialize and restore calendar boundaries', () => {
  const source = '2024-05-19T16:42:37';
  const cases = [
    [StartOfHourMapper, '2024-05-19T16', '2024-05-19T16:00:00.000Z'],
    [StartOfDayMapper, '2024-05-19', '2024-05-19T00:00:00.000Z'],
    [StartOfWeekMapper, '2024-05-13 (W20)', '2024-05-13T00:00:00.000Z'],
    [StartOfMonthMapper, '2024-05', '2024-05-01T00:00:00.000Z'],
    [StartOfQuarterMapper, '2024-Q2', '2024-04-01T00:00:00.000Z'],
    [StartOfYearMapper, '2024', '2024-01-01T00:00:00.000Z'],
  ];
  for (const [Mapper, key, instant] of cases) {
    const mapper = new Mapper({ maxDownstreamKeys: 12 });
    const [mapping] = mapper.mapPartitionKey(source);
    assert.equal(mapping.partitionKey, key);
    assert.deepEqual(mapping.upstreamPartitionKeys, [source]);
    assert.equal(mapping.partitionDate.toISOString(), instant);
    assert.equal(mapper.toDownstream(source), key);
    assert.equal(mapper.decodeDownstream(key).toISOString(), instant);
    assert.equal(mapper.toPartitionDate(key).toISOString(), instant);
    assert.equal(mapper.encodeUpstream(new Date('2024-05-19T16:42:37Z')), source);
    assert.equal(mapper.formatDownstream(new Date(instant)), key);
    const restored = deserializeTemporalPartitionMapper(mapper.toDefinition());
    assert.deepEqual(restored.toDefinition(), mapper.toDefinition());
    assert.equal(restored.toDownstream(source), key);
  }
});

test('temporal formats handle ISO weeks, offsets, leap dates and timezones', () => {
  const week = new StartOfDayMapper({ inputFormat: '%G-W%V-%u', outputFormat: '%F' });
  assert.equal(week.toDownstream('2020-W53-7'), '2021-01-03');
  assert.equal(week.toDownstream('2020-W01-1'), '2019-12-30');
  assert.throws(() => week.toDownstream('2021-W53-1'), /does not exist/);
  assert.throws(() => week.toDownstream('2020-W54-1'), /ISO week/);
  const ordinal = new StartOfDayMapper({ inputFormat: '%Y-%j', outputFormat: '%F' });
  assert.equal(ordinal.toDownstream('2024-060'), '2024-02-29');
  assert.throws(() => ordinal.toDownstream('2023-366'), /day of year/);
  const named = new StartOfDayMapper({ inputFormat: '%B %e %Y %I:%M %p %z', outputFormat: '%F %T %z' });
  assert.equal(named.toDownstream('February 29 2024 12:30 PM +0200'), '2024-02-29 00:00:00 +0000');
  assert.throws(() => named.toDownstream('February 29 2024 12:30 PM +2460'), /offset/);
  const eastern = new StartOfDayMapper({ timezone: 'America/New_York', inputFormat: '%F %T%z', outputFormat: '%F %T%z' });
  assert.equal(eastern.toDownstream('2024-03-10 12:00:00Z'), '2024-03-10 00:00:00-0500');
  assert.equal(eastern.toDownstream('2024-03-11 12:00:00Z'), '2024-03-11 00:00:00-0400');
  const quarter = new StartOfDayMapper({ inputFormat: '%Y-Q{quarter}', outputFormat: '%Y-%m-%d' });
  assert.equal(quarter.toDownstream('2024-Q3'), '2024-07-01');
  assert.throws(() => quarter.toDownstream('2024-Q5'), /quarter/);
  const formats = new StartOfDayMapper({ inputFormat: '%s', outputFormat: '%Y %y %m %d %e %H %k %I %l %M %S %f %j %U %W %V %G %u %w %a %A %b %B %p %z %Z %s %%' });
  const formatted = formats.toDownstream('1709164800');
  assert.match(formatted, /2024 24 02 29/);
  assert.match(formatted, /Thursday/);
  assert.match(formatted, /February/);
  const shortYear = new StartOfDayMapper({ inputFormat: '%D', outputFormat: '%F' });
  assert.equal(shortYear.toDownstream('12/31/69'), '1969-12-31');
  assert.equal(shortYear.toDownstream('01/01/68'), '2068-01-01');
});

test('temporal mapper validation reports invalid formats, keys and dates', () => {
  for (const options of [
    null, { timezone: '' }, { timezone: 'Invalid/Zone' }, { maxDownstreamKeys: 0 },
    { inputFormat: '' }, { inputFormat: '%Q' }, { outputFormat: '%' },
  ]) assert.throws(() => new StartOfDayMapper(options));
  const mapper = new StartOfDayMapper();
  assert.throws(() => mapper.mapPartitionKey(''), /partition key/i);
  assert.throws(() => mapper.mapPartitionKey('2024-02-30T10:00:00'), /invalid date/);
  assert.throws(() => mapper.mapPartitionKey('2024-01-01T00:00:00', new Date(NaN)), /valid Date/);
  assert.throws(() => mapper.decodeDownstream('wrong'), /does not match/);
  assert.throws(() => mapper.encodeUpstream('2024'), /Date/);
  assert.throws(() => mapper.formatDownstream(new Date(NaN)), /valid Date/);
});

test('Airflow date macros format, parse and compare dates and timezones', () => {
  const { datetime, timedelta, dateutil, time, ds_add, ds_format, ds_format_locale, datetime_diff_for_humans } =
    createAirflowMacros('Europe/Berlin');
  const date = datetime(2024, 2, 29, 13, 5, 6, 123456, { tzinfo: dateutil.tz.UTC });
  assert.equal(date.isoformat(), '2024-02-29T13:05:06.123456+00:00');
  assert.equal(date.isoformat(' ', 'milliseconds'), '2024-02-29 13:05:06.123+00:00');
  assert.equal(date.isoformat('T', 'minutes'), '2024-02-29T13:05+00:00');
  assert.equal(date.strftime('%A %a %B %b %d %e %Y %y %H %I %M %S %f %p %j %w %u %z %Z %%'), 
    'Thursday Thu February Feb 29 29 2024 24 13 01 05 06 123456 PM 060 4 4 +0000 UTC %');
  assert.equal(date.isoweekday(), 4);
  assert.equal(date.timestamp(), Date.parse('2024-02-29T13:05:06.123Z') / 1000 + 0.000456);
  assert.equal(JSON.stringify(date), '"2024-02-29T13:05:06.123456+00:00"');
  assert.equal(String(date), '2024-02-29 13:05:06.123456+00:00');
  assert.equal(datetime.fromisoformat('2024-02-29T13:05:06.123456Z').isoformat(), date.isoformat());
  assert.equal(datetime.fromisoformat('2024-01-01T00:30:00+05:30').isoformat(), '2024-01-01T00:30:00+05:30');
  assert.equal(datetime.fromisoformat('2024-01-01T00:30:00-0430').strftime('%Y-%m-%d %H:%M %z'), '2024-01-01 00:30 -0430');
  assert.equal(datetime.fromtimestamp(0, { name: 'UTC+05:30', offsetMinutes: 330 }).isoformat(), '1970-01-01T05:30:00+05:30');
  assert.equal(datetime.strptime('29 February 2024 01:05 PM +0000', '%d %B %Y %I:%M %p %z').strftime('%F %H:%M'), 
    '%F 13:05');
  assert.equal(datetime.strptime('2024-060', '%Y-%j').isoformat(), '2024-02-29T00:00:00');
  assert.equal(dateutil.parser.parse('2024-02-29').day, 29);
  assert.equal(dateutil.parser.parse('February 29, 2024').month, 2);
  assert.equal(dateutil.parser.isoparse('2024-02-29T01:02:03Z').hour, 1);
  assert.equal(datetime.now(dateutil.tz.gettz('Europe/Berlin')).tzinfo.name, 'Europe/Berlin');
  assert.ok(datetime.today().year >= 2024);
  assert.ok(datetime.utcnow().year >= 2024);
  assert.equal(datetime.fromtimestamp(0, dateutil.tz.UTC).isoformat(), '1970-01-01T00:00:00+00:00');
  assert.equal(time.gmtime(0).tm_year, 1970);
  assert.equal(time.gmtime(0).tm_wday, 3);
  assert.equal(time.localtime(0).tm_yday >= 1, true);
  assert.match(time.strftime('%Y', '2024-02-29'), /2024/);
  assert.equal(typeof time.ctime(0), 'string');
  assert.equal(typeof time.time(), 'number');
  assert.equal(ds_add('2024-02-28', 2), '2024-03-01');
  assert.equal(ds_add('2024-01-01', -1), '2023-12-31');
  assert.equal(ds_format('2024-02-29', '%F', '%Y/%m/%d'), '2024/02/29');
  assert.equal(ds_format_locale('2024-02-29', '%F', 'EEEE, MMMM d, yyyy', 'en_US'), 'Thursday, February 29, 2024');
  for (const distance of [1, 60, 3600, 86400, 2592000, 31536000]) {
    assert.equal(typeof datetime_diff_for_humans(distance * 1000, 0), 'string');
  }
  const negative = timedelta({ days: -1, seconds: 1, microseconds: 5 });
  assert.equal(negative.days, -1);
  assert.equal(negative.seconds, 1);
  assert.equal(negative.microseconds, 5);
  assert.equal(negative.total_seconds(), -86398.999995);
  assert.match(String(timedelta({ weeks: 1, hours: 2, minutes: 3, milliseconds: 4 })), /7 days/);
  assert.equal(timedelta.resolution.total_seconds(), 0.000001);
});

test('Airflow random and JSON macros support reproducible values and validation', () => {
  const { random, json, uuid, datetime, timedelta, dateutil, ds_format } = createAirflowMacros('UTC');
  random.seed('seed');
  const values = [random.random(), random.randint(1, 4), random.randrange(10, 0, -2), random.choice('abc'), random.uniform(2, 3)];
  random.seed('seed');
  assert.deepEqual([random.random(), random.randint(1, 4), random.randrange(10, 0, -2), random.choice('abc'), random.uniform(2, 3)], values);
  assert.deepEqual(json.loads(json.dumps({ a: 1 })), { a: 1 });
  assert.match(uuid.uuid4(), /^[0-9a-f-]{36}$/);
  for (const action of [
    () => random.randint(3, 1), () => random.choice([]), () => random.randrange(0, 1, 0),
    () => random.randrange(2, 1), () => datetime(2023, 2, 29), () => datetime(2024, 1, 1, { tzinfo: 3 }),
    () => datetime.fromisoformat('bad'), () => datetime.strptime('bad', '%Y'),
    () => datetime.strptime('2024-367', '%Y-%j'), () => datetime.strptime('13 PM', '%I %p'),
    () => datetime.strptime('1', '%Q'), () => timedelta(1, 2, 3, 4), () => dateutil.parser.parse('bad'),
    () => ds_format('x', '%', '%Y'),
  ]) assert.throws(action);
});

test('date macros format localized times and validate inputs', () => {
  const { datetime, timedelta, dateutil, random, ds_format_locale, datetime_diff_for_humans } = createAirflowMacros('UTC');
  const naive = datetime(2024, 2, 29, 13, 5, 6, 123456);
  assert.equal(naive.toDate().getTime(), Math.floor(+naive));
  assert.equal(typeof naive.timestamp(), 'number');
  assert.equal(+timedelta({ seconds: 1, microseconds: 500 }), 1000.5);
  assert.equal(datetime.strptime('2024-02-29  UTC %', '%Y-%m-%d %Z %%').tzinfo.name, 'UTC');
  assert.equal(datetime.strptime('2024-02-29 GMT', '%Y-%m-%d %Z').tzinfo.name, 'UTC');
  assert.equal(ds_format_locale('2024-02-29 13:05:06', '%Y-%m-%d %H:%M:%S', 'M MM H HH h hh m mm s ss a', 'en_US'),
    '2 02 13 13 1 01 5 05 6 06 PM');
  assert.equal(typeof datetime_diff_for_humans('2024-02-29T00:00:00Z', '2024-02-28T00:00:00Z'), 'string');
  assert.ok(random.random() >= 0 && random.random() < 1);
  for (const action of [
    () => naive.isoformat('T', 'invalid'), () => dateutil.tz.gettz(''), () => datetime(1.5, 1, 1),
    () => timedelta({ seconds: Infinity }), () => datetime_diff_for_humans('invalid'),
    () => datetime.fromisoformat(42), () => datetime.fromtimestamp('bad'),
  ]) assert.throws(action);
});
