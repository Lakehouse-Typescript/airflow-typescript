import assert from 'node:assert/strict';
import test from 'node:test';
import {
  createRunIdSuffix, DagRunIdError, formatDagRunIdTimestamp, generateDagRunId,
  hasDisallowedDoubleDots, validateDagRunId,
} from '../dist/dag-run-id.js';

test('run IDs honor configured patterns, reserved prefixes and timestamp precision', () => {
  const patternKey = 'AIRFLOW__SCHEDULER__ALLOWED_RUN_ID_PATTERN';
  const dotsKey = 'AIRFLOW__CORE__ALLOW_DOUBLE_DOT_IN_IDS';
  const previous = [process.env[patternKey], process.env[dotsKey]];
  try {
    delete process.env[patternKey];
    delete process.env[dotsKey];
    assert.equal(formatDagRunIdTimestamp(new Date('2026-01-02T03:04:05Z')), '2026-01-02T03:04:05+00:00');
    assert.equal(formatDagRunIdTimestamp(new Date('2026-01-02T03:04:05.123Z')), '2026-01-02T03:04:05.123000+00:00');
    const date = new Date('2026-01-02T03:04:05Z');
    assert.match(createRunIdSuffix(), /^[a-zA-Z0-9]{8}$/);
    validateDagRunId('manual', generateDagRunId('manual', date, date));
    validateDagRunId('scheduled', generateDagRunId('scheduled', date, null));
    assert.throws(() => validateDagRunId('manual', 'scheduled__reserved'), DagRunIdError);
    for (const id of [null, '', 'x'.repeat(251), 'bad..id', 'bad space']) {
      assert.throws(() => validateDagRunId('manual', id), DagRunIdError);
    }
    process.env[dotsKey] = 'true';
    assert.equal(hasDisallowedDoubleDots('a..b'), false);
    validateDagRunId('manual', 'a..b');
    process.env[patternKey] = '(?ix) \\A (?P<name>[a-z]+) [#] (?P=name) \\Z # repeated name\n';
    validateDagRunId('manual', 'Report#report');
    validateDagRunId('manual', 'data#data');
    assert.throws(() => validateDagRunId('manual', 'data#other'), DagRunIdError);
    process.env[patternKey] = 'abc';
    assert.throws(() => validateDagRunId('manual', 'xabc'), DagRunIdError);
    process.env[patternKey] = '';
    assert.throws(() => validateDagRunId('manual', 'abc'), DagRunIdError);
    process.env[patternKey] = '[';
    assert.throws(() => validateDagRunId('manual', 'abc'), /valid regular expression/);
  } finally {
    for (const [index, key] of [patternKey, dotsKey].entries()) {
      if (previous[index] === undefined) delete process.env[key]; else process.env[key] = previous[index];
    }
  }
});

test('configured run IDs match escaped hashes and spaces', () => {
  const key = 'AIRFLOW__SCHEDULER__ALLOWED_RUN_ID_PATTERN';
  const previous = process.env[key];
  try {
    process.env[key] = String.raw`(?x) \A report \# daily \ space \Z`;
    validateDagRunId('manual', 'report#daily space');
    assert.throws(() => validateDagRunId('manual', 'report#dailyspace'), DagRunIdError);
  } finally {
    if (previous === undefined) delete process.env[key]; else process.env[key] = previous;
  }
});
