import assert from 'node:assert/strict';
import test from 'node:test';
import {
  normalizeDagRunIdentity, normalizeDagRunState, normalizeDagRunStates, normalizeTriggerDagRunRequest,
  TriggerDagPausedError, TriggerDagRunError,
} from '../dist/trigger-dag-run-types.js';
import { collectAirflowProviderMetadata, collectProviderDefaultConnections } from '../dist/connection-provider.js';
import { encodeStoredTaskId, decodeStoredTaskId } from '../dist/storage/task-identity.js';
import { findReservedXComValueKeys } from '../dist/serialization-keys.js';
import { durationMs, parseDuration } from '../dist/duration.js';
import { ExecutorConfiguration } from '../dist/executor/executor-configuration.js';

test('DAG run requests normalize dates, states, and configuration', () => {
  const request = { dagId: 'report', runId: 'run', logicalDate: '2026-01-01',
    runAfter: '2026-01-02T10:00:00+02:00', conf: { nested: [1, true] },
    resetDagRun: false, failWhenDagIsPaused: true, note: 'Review' };
  const normalized = normalizeTriggerDagRunRequest(request);
  assert.deepEqual(normalized, { ...request, logicalDate: '2026-01-01T00:00:00.000Z',
    runAfter: '2026-01-02T08:00:00.000Z' });
  assert.ok(Object.isFrozen(normalized));
  assert.notEqual(normalized.conf, request.conf);
  assert.equal(normalizeTriggerDagRunRequest({ ...request, logicalDate: null }).logicalDate, null);
  for (const value of [null, [], 'run', {}, { dagId: '', runId: 'run' },
    { dagId: 'report', runId: 'a'.repeat(251) }, { dagId: 'a\u0001', runId: 'run' }]) {
    assert.throws(() => normalizeDagRunIdentity(value), TypeError);
  }
  for (const change of [{ resetDagRun: 1 }, { failWhenDagIsPaused: null }, { note: 1 },
    { note: 'a'.repeat(1001) }, { logicalDate: undefined }, { runAfter: null },
    { conf: [] }, { conf: null }, { logicalDate: '2026-02-30' }, { runAfter: 'invalid' }]) {
    assert.throws(() => normalizeTriggerDagRunRequest({ ...request, ...change }), TypeError);
  }
  assert.deepEqual(normalizeDagRunStates(null, ['queued'], 'states'), ['queued']);
  assert.deepEqual(normalizeDagRunStates(['success', 'success', 'failed'], [], 'states'), ['success', 'failed']);
  for (const value of ['success', ['unknown'], [null]]) {
    assert.throws(() => normalizeDagRunStates(value, [], 'states'), TypeError);
  }
  assert.equal(normalizeDagRunState(null), null);
  assert.equal(normalizeDagRunState('running'), 'running');
  assert.throws(() => normalizeDagRunState('unknown'), TypeError);
  assert.equal(new TriggerDagPausedError('report').message, 'DAG "report" is paused.');
  assert.equal(new TriggerDagRunError('missing', 404).statusCode, 404);
});

test('provider metadata and default connections validate their contracts', () => {
  const metadata = { packageName: 'example', description: 'Example', version: '1' };
  const provider = { name: 'example', airflowProvider: metadata,
    defaultConnections: [{ connectionId: 'db', connType: 'example', extra: { region: 'west' } }] };
  assert.deepEqual(collectAirflowProviderMetadata([{ name: 'empty' }, provider])[0].providerInfo,
    { package_name: 'example', name: 'example', description: 'Example', documentation_url: null });
  const [connection] = collectProviderDefaultConnections([provider]);
  assert.notEqual(connection.extra, provider.defaultConnections[0].extra);
  assert.ok(Object.isFrozen(connection.extra));
  for (const value of [null, [], { ...metadata, packageName: '' }, { ...metadata, description: 1 },
    { ...metadata, version: '' }, { ...metadata, name: '' }, { ...metadata, documentationUrl: 1 },
    { ...metadata, providerInfo: [] }]) {
    assert.throws(() => collectAirflowProviderMetadata([{ name: 'example', airflowProvider: value }]), TypeError);
  }
  for (const providers of [[null], [{ name: '' }], [{ name: 'example', defaultConnections: {} }],
    [provider, { ...provider, name: 'other' }]]) {
    assert.throws(() => collectProviderDefaultConnections(providers), TypeError);
  }
});

test('stored task identities and reserved values preserve legacy inputs', () => {
  assert.equal(encodeStoredTaskId('work', null, null), 'work');
  assert.throws(() => encodeStoredTaskId('work', null, 1), TypeError);
  for (const id of ['', 'bad\u001fid']) assert.throws(() => encodeStoredTaskId('work', id, 1), TypeError);
  for (const index of [null, 0, 1.5]) assert.throws(() => encodeStoredTaskId('work', 'region', index), RangeError);
  const encoded = encodeStoredTaskId('work', 'region', 2);
  assert.deepEqual(decodeStoredTaskId(encoded), { taskId: 'work', regionId: 'region', regionIndex: 2 });
  for (const taskId of ['work', 'work\u001fregion', 'work\u001fregion\u001f0', 'work\u001f\u001f1']) {
    assert.deepEqual(decodeStoredTaskId(taskId), { taskId, regionId: null, regionIndex: null });
  }
  assert.equal(findReservedXComValueKeys('plain text'), null);
  assert.equal(findReservedXComValueKeys('{"__type":1}', 'value', false), null);
  assert.equal(findReservedXComValueKeys('123'), null);
  assert.deepEqual(findReservedXComValueKeys({ rows: ['{"__type":1,"__id__":2}'] }),
    { path: 'value.rows[0]', keys: ['__id__', '__type'] });
  assert.equal(findReservedXComValueKeys({ rows: [null, false, { value: 'ok' }] }), null);
});

test('duration and executor settings validate their supported formats', () => {
  assert.equal(durationMs(1.25, 'delay'), 1250);
  assert.equal(durationMs('1w2d3h4m5.006s', 'delay'), 788645006);
  assert.equal(durationMs('P1DT2H3M4.005S', 'delay'), 93784005);
  assert.deepEqual(parseDuration('P2Y3M1D', 'interval', true), { years: 2, months: 3, milliseconds: 86400000 });
  for (const value of [-1, Infinity, 0.0001, {}, 'P', 'bad', 'P1M', 'P999999999999999999Y']) {
    assert.throws(() => durationMs(value, 'delay'), TypeError);
  }
  assert.throws(() => new ExecutorConfiguration(undefined, ''), TypeError);
  for (const value of ['LocalExecutor=x', 'LocalExecutor;bad', 'LocalExecutor;a=b=c',
    'LocalExecutor:bad:extra', 'bad name', 'A,A', 'alias:A,A']) {
    assert.throws(() => new ExecutorConfiguration(value, 'LocalExecutor', true), TypeError);
  }
  const defaults = new ExecutorConfiguration(undefined);
  assert.equal(defaults.resolve(null), 'LocalExecutor');
  assert.equal(defaults.resolve(null, 'custom'), 'custom');
  const configured = new ExecutorConfiguration('LocalExecutor;analytics=report:RemoteExecutor', 'LocalExecutor', true);
  assert.equal(configured.resolve('analytics', 'RemoteExecutor'), 'analytics::report');
  assert.equal(configured.resolve('analytics', 'report'), 'analytics::report');
  assert.throws(() => configured.resolve('other', 'report'), TypeError);
});
