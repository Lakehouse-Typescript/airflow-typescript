import assert from 'node:assert/strict';
import test from 'node:test';
import { createAirflowMacros } from '../dist/template-macros.js';

test('date macros accept date objects and named zones and reject invalid calendar inputs', () => {
  const { datetime, timedelta, dateutil, random, datetime_diff_for_humans } = createAirflowMacros('UTC');
  const date = datetime(2024, 2, 29, 12, 30, { tzinfo: { name: 'Europe/Berlin' } });
  assert.equal(date.tzinfo.name, 'Europe/Berlin');
  assert.equal(date.microsecond, 0);
  assert.equal(typeof datetime_diff_for_humans(date, new Date('2024-02-29T10:30:00Z')), 'string');
  assert.equal(typeof datetime_diff_for_humans(new Date('2024-02-29T10:30:00Z'), date), 'string');
  assert.equal(datetime.strptime('2024   02', '%Y   %m').month, 2);
  assert.throws(() => datetime.strptime('NotAMonth 01 2024', '%B %d %Y'), /Month/);
  assert.throws(() => timedelta({ weeks: 1e308 }), /finite/);
  assert.equal(dateutil.tz.gettz('UTC').name, 'UTC');
  const named = datetime(2024, 2, 29, 12, 30, { tzinfo: 'Europe/Berlin' });
  assert.equal(named.tzinfo.name, 'Europe/Berlin');
  assert.equal(named.isoformat(), '2024-02-29T12:30:00+01:00');
  assert.equal(datetime.fromtimestamp(0, 'UTC').tzinfo.name, 'UTC');
  assert.throws(() => random.randrange(1.5, 4), /safe integer/);
  assert.throws(() => random.randrange(0, 4, 0.5), /safe integer/);
});
