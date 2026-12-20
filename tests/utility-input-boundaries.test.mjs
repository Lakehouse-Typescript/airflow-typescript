import assert from 'node:assert/strict';
import test from 'node:test';
import '../dist/index.js';
import { waitForAbortable } from '../dist/abort.js';
import { formatAirflowTimestamp, parseAirflowDate } from '../dist/airflow-date.js';
import { getConfiguredDagBundles } from '../dist/dag-bundle-config.js';
import { normalizeDeadlineCallbackQueues } from '../dist/deadline-callback-queues.js';
import { externalYamlMarkers } from '../dist/external-task-yaml-marker.js';
import { SchedulePlanner } from '../dist/scheduler.js';
import { getTaskGroupScope, withTaskGroupScope } from '../dist/task-group-context.js';
import { normalizeTriggerQueues } from '../dist/trigger-queues.js';
import { parseZonedDate } from '../dist/zoned-date.js';

test('queue and bundle configuration validates malformed entries', () => {
  assert.equal(normalizeTriggerQueues(undefined), undefined);
  assert.deepEqual(normalizeTriggerQueues([' default ', 'default', 'other']), ['default', 'other']);
  for (const value of [null, [], [''], [1], ['x'.repeat(251)]]) assert.throws(() => normalizeTriggerQueues(value), TypeError);
  assert.deepEqual(normalizeDeadlineCallbackQueues(undefined), {});
  const runner = () => {};
  assert.equal(normalizeDeadlineCallbackQueues({ default: runner }).default, runner);
  for (const value of [null, [], 'queue', { ' ': runner }, { default: 1 }]) {
    assert.throws(() => normalizeDeadlineCallbackQueues(value), TypeError);
  }
  const key = 'AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST';
  const previous = process.env[key];
  try {
    for (const value of ['[', '{}', '[null]', '[{"name":".."}]', '[{"name":""}]']) {
      process.env[key] = value;
      assert.throws(getConfiguredDagBundles, TypeError);
    }
  } finally {
    if (previous === undefined) delete process.env[key]; else process.env[key] = previous;
  }
});

test('dates, task group scopes and YAML markers validate their boundaries', () => {
  const date = parseAirflowDate('2026-02-03 04:05:06', 'date');
  assert.equal(formatAirflowTimestamp(date), '2026-02-03T04:05:06.000+00:00');
  assert.throws(() => parseAirflowDate('2026-02-30', 'date'), /valid timestamp/);
  assert.throws(() => parseZonedDate('2026-02-30', 'UTC', 'date'), /invalid date or time/);
  assert.equal(parseZonedDate('2026-02-03T04:05:06+02:00', 'UTC', 'date').toISOString(), '2026-02-03T02:05:06.000Z');
  const scope = {};
  assert.throws(() => withTaskGroupScope(scope, () => Promise.resolve()), /synchronous/);
  assert.equal(getTaskGroupScope(), null);
  assert.throws(() => externalYamlMarkers.ExternalTaskMarker.create('marker', {}, { unknown: 1 }), /recursion_depth/);
});

test('abortable operations and schedule planning report invalid state', async () => {
  const alreadyAborted = new AbortController();
  alreadyAborted.abort(null);
  await assert.rejects(waitForAbortable(Promise.reject(new Error('late failure')), alreadyAborted.signal), /aborted/);
  const controller = new AbortController();
  const pending = waitForAbortable(new Promise(() => {}), controller.signal);
  controller.abort(new Error('stopped'));
  await assert.rejects(pending, /stopped/);
  assert.equal(await waitForAbortable(Promise.resolve(42), new AbortController().signal), 42);
  const planner = new SchedulePlanner();
  const dag = { timetable: { periodic: true } };
  const now = new Date('2026-01-01T00:00:00Z');
  assert.throws(() => planner.planDueRuns(dag, null, now, 0), /maxRuns/);
  assert.throws(() => planner.planDueRuns(dag, null, new Date(NaN)), /valid date/);
  const run = { runAfter: now };
  planner.nextRunInfo = () => run;
  assert.throws(() => planner.planDueRuns(dag, run, now), /did not advance/);
});
