import assert from 'node:assert/strict';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import {
  ChainRetryPolicy, ExceptionRetryPolicy, RetryAction, RetryDecision, RetryPolicy, RetryRule,
} from '../dist/retry-policy.js';
import {
  getRemoteTaskErrorClassNames, hydrateRetryDecision, isRetryDecision, isRetryPolicy,
  matchesRetryRule, serializeRetryDecision, setRemoteTaskErrorClassNames,
} from '../dist/retry-policy.js';
import { createConnectionTestProviderMap, testConnection } from '../dist/connection-testing.js';
import {
  collectAirflowPlugins, getAirflowPluginMacros, loadAirflowPluginsFromConfig, registerAirflowPluginMacros,
} from '../dist/airflow-plugin.js';
import {
  AsyncCallback, SyncCallback, DeadlineAlert, DeadlineReference, createDeadlineRunContext, normalizeDeadlineAlerts,
} from '../dist/deadlines.js';

test('retry decisions retain their bounds and validate serialized results', () => {
  const decisions = [
    RetryDecision.default(' use defaults '),
    RetryDecision.retry({ delayMs: 0, reason: 'retry now' }),
    RetryDecision.fail('stop'),
    RetryDecision.reschedule({ delayMs: 20, maxReschedules: 3, rescheduleTimeoutMs: 400, reason: 'wait' }),
  ];
  for (const decision of decisions) {
    assert.ok(isRetryDecision(decision));
    assert.ok(Object.isFrozen(decision));
    assert.deepEqual(serializeRetryDecision(hydrateRetryDecision(serializeRetryDecision(decision))),
      serializeRetryDecision(decision));
    assert.equal(decision.withReason(' revised ').reason, 'revised');
  }
  assert.equal(RetryDecision.fail('  ').reason, null);
  assert.equal(isRetryDecision({ action: 'retry' }), false);
  assert.throws(() => serializeRetryDecision({}), /RetryDecision/);
  assert.throws(() => RetryDecision.retry({ delayMs: -1 }), /delay/);
  assert.throws(() => RetryDecision.retry({ delayMs: 0.5 }), /delay/);
  assert.throws(() => RetryDecision.retry({ maxReschedules: 1 }), /only/);
  assert.throws(() => RetryDecision.reschedule({}), /must set/);
  assert.throws(() => RetryDecision.reschedule({ maxReschedules: -1 }), /maxReschedules/);
  assert.throws(() => RetryDecision.fail(7), /reasons/);
  for (const value of [null, {}, { action: 'unknown' }, { ...serializeRetryDecision(decisions[0]), reason: 3 }]) {
    assert.throws(() => hydrateRetryDecision(value), TypeError);
  }
  for (const [index, change] of [
    [0, { delayMs: 1 }], [1, { maxReschedules: 1 }], [2, { rescheduleTimeoutMs: 1 }],
  ]) {
    assert.throws(() => hydrateRetryDecision({ ...serializeRetryDecision(decisions[index]), ...change }), TypeError);
  }
  assert.throws(() => hydrateRetryDecision({ ...serializeRetryDecision(decisions[3]), maxReschedules: null,
    rescheduleTimeoutMs: null }), /must set/);
});

test('exception rules match local and remote errors and apply defaults', () => {
  class TemporaryError extends Error {}
  class TimeoutError extends TemporaryError {}
  const error = new TimeoutError('timeout');
  const rules = [
    new RetryRule({ exception: RangeError, action: RetryAction.FAIL }),
    new RetryRule({ exception: TemporaryError, retryDelayMs: 15, reason: 'temporary' }),
    new RetryRule({ exception: 'TimeoutError', action: RetryAction.FAIL }),
  ];
  assert.equal(new ExceptionRetryPolicy({ rules }).evaluate(error).delayMs, 15);
  assert.equal(matchesRetryRule(error, new RetryRule({ exception: TimeoutError, matchSubclasses: false })), true);
  assert.equal(matchesRetryRule(error, new RetryRule({ exception: TemporaryError, matchSubclasses: false })), false);
  assert.equal(matchesRetryRule(error, new RetryRule({ exception: 'package.TimeoutError' })), true);
  const remote = new Error('remote');
  setRemoteTaskErrorClassNames(remote, ['TimeoutError', 'TemporaryError', 'Error']);
  assert.deepEqual(getRemoteTaskErrorClassNames(remote), ['TimeoutError', 'TemporaryError', 'Error']);
  assert.equal(matchesRetryRule(remote, new RetryRule({ exception: TemporaryError })), true);
  assert.equal(matchesRetryRule(remote, new RetryRule({ exception: TemporaryError, matchSubclasses: false })), false);
  assert.equal(matchesRetryRule(remote, new RetryRule({ exception: 'pkg.TimeoutError', matchSubclasses: false })), true);
  for (const action of [RetryAction.RETRY, RetryAction.FAIL, RetryAction.DEFAULT, RetryAction.RESCHEDULE]) {
    const rule = new RetryRule({ exception: 'TimeoutError', action,
      ...(action === RetryAction.RESCHEDULE ? { maxReschedules: 2, rescheduleTimeoutMs: 50 } : {}) });
    assert.equal(new ExceptionRetryPolicy({ rules: [rule] }).evaluate(error).action, action);
  }
  for (const action of [RetryAction.RETRY, RetryAction.FAIL, RetryAction.DEFAULT]) {
    assert.equal(new ExceptionRetryPolicy({ rules: [], defaultAction: action }).evaluate(error).action, action);
  }
  for (const options of [null, { exception: '' }, { exception: 4 }, { exception: Error, action: 'bad' },
    { exception: Error, matchSubclasses: 'yes' }, { exception: Error, action: RetryAction.RESCHEDULE },
    { exception: Error, maxReschedules: 1 }]) {
    assert.throws(() => new RetryRule(options));
  }
  assert.throws(() => new ExceptionRetryPolicy({ rules: [{}] }), /rules/);
  assert.throws(() => new ExceptionRetryPolicy({ rules: [], defaultAction: RetryAction.RESCHEDULE }), /defaultAction/);
});

test('chained retry policies continue after defaults and policy errors', async () => {
  class Broken extends RetryPolicy { evaluate() { throw new Error('unavailable'); } }
  class Invalid extends RetryPolicy { evaluate() { return {}; } }
  class Default extends RetryPolicy { evaluate() { return RetryDecision.default('defer'); } }
  class Retry extends RetryPolicy { evaluate() { return RetryDecision.retry({ delayMs: 42 }); } }
  assert.equal(isRetryPolicy(null), false);
  assert.equal(isRetryPolicy(new Retry()), true);
  assert.throws(() => new ChainRetryPolicy([{}]), /RetryPolicy/);
  const error = new Error('failed');
  const result = await new ChainRetryPolicy([new Broken(), new Invalid(), new Default(), new Retry()]).evaluate(error, 1, 3);
  assert.equal(result.delayMs, 42);
  assert.match(result.reason, /unavailable/);
  assert.match(result.reason, /defer/);
  assert.equal((await new ChainRetryPolicy([]).evaluate(error, 1, 3)).action, RetryAction.DEFAULT);
  assert.match((await new ChainRetryPolicy([new Default()]).evaluate(error, 1, 3)).reason, /defer/);
});

test('connection test providers normalize names, mask secrets, and report errors', async () => {
  const connection = { id: 'db', type: ' Demo ', host: null, port: null, login: null, password: 'password123',
    schema: null, extra: { token: 'secret-token' } };
  const provider = { connectionTypes: ['demo', 'OTHER'], testConnection(value, options) {
    assert.equal(value, connection);
    assert.ok(options.signal instanceof AbortSignal);
    return '  password123 secret-token  ';
  } };
  const providers = createConnectionTestProviderMap([provider, provider]);
  assert.deepEqual(await testConnection(connection, providers, new AbortController().signal),
    { status: true, message: '*** ***' });
  assert.deepEqual(await testConnection({ ...connection, type: 'missing' }, providers),
    { status: false, message: 'Connection type "missing" does not provide a connection test.' });
  for (const [implementation, expected] of [
    [() => undefined, { status: true, message: 'Connection test succeeded.' }],
    [() => { throw new Error('password123 failed'); }, { status: false, message: '*** failed' }],
    [() => { throw 'secret-token failed'; }, { status: false, message: '*** failed' }],
  ]) {
    const map = createConnectionTestProviderMap([{ connectionTypes: ['demo'], testConnection: implementation }]);
    assert.deepEqual(await testConnection(connection, map), expected);
  }
  for (const invalid of [null, {}, { connectionTypes: [], testConnection() {} },
    { connectionTypes: [' '], testConnection() {} }, { connectionTypes: [3], testConnection() {} }]) {
    assert.throws(() => createConnectionTestProviderMap([invalid]), TypeError);
  }
  assert.throws(() => createConnectionTestProviderMap([provider, { ...provider }]), /more than one/);
});

test('PostgreSQL connection settings validate before opening a connection', async () => {
  const providers = createConnectionTestProviderMap();
  const connection = { id: 'db', type: 'postgres', host: 'localhost', port: 5432, login: 'user',
    password: 'password', schema: 'db', extra: {} };
  for (const [overrides, signal, pattern] of [
    [{ host: null }, undefined, /requires a host/],
    [{ host: ' ' }, undefined, /requires a host/],
    [{ port: 0 }, undefined, /port/],
    [{ port: 65536 }, undefined, /port/],
    [{ extra: { sslmode: 3 } }, undefined, /sslmode/],
    [{ extra: { sslmode: 'bad' } }, undefined, /Unsupported/],
    [{ extra: { ssl: {}, sslmode: 'require' } }, undefined, /either ssl/],
    [{ extra: { ssl: {}, sslcert: '/path' } }, undefined, /either ssl/],
    [{}, AbortSignal.abort(), /aborted/],
    [{ host: '/tmp', extra: { sslmode: 'disable', user: 'ignored', database: 'ignored', application_name: 'test' } },
      AbortSignal.abort(), /aborted/],
  ]) {
    const result = await testConnection({ ...connection, ...overrides }, providers, signal);
    assert.equal(result.status, false);
    assert.match(result.message, pattern);
  }
});

test('deadline references, callbacks and names are validated and serialized', () => {
  const fn = () => {};
  const sync = new SyncCallback(fn, { kwargs: { threshold: 5 }, executor: 'local' });
  const asyncCallback = new AsyncCallback(fn, { queue: 'alerts' });
  const reference = DeadlineReference.FIXED_DATETIME(new Date('2026-01-02T00:00:00Z'));
  const alert = new DeadlineAlert({ reference, intervalMs: -100, callback: sync });
  const named = new DeadlineAlert({ name: 'late', reference: DeadlineReference.AVERAGE_RUNTIME({ maxRuns: 5, minRuns: 2 }),
    intervalMs: 10, callback: asyncCallback });
  const normalized = normalizeDeadlineAlerts([alert, named]);
  assert.equal(normalized[0].name, 'deadline_1');
  assert.deepEqual(normalized[0].toDefinition('deadline_1'), {
    name: 'deadline_1', reference, intervalMs: -100, callbackKind: 'sync', kwargs: { threshold: 5 }, executor: 'local',
  });
  assert.equal(normalized[1].toDefinition('late').queue, 'alerts');
  assert.deepEqual(normalizeDeadlineAlerts(null), []);
  assert.equal(new AsyncCallback(fn).queue, 'default');
  assert.deepEqual(createDeadlineRunContext({ runId: 'r' }, { name: 'late', deadlineAt: new Date(123) }),
    { dag_run: { runId: 'r' }, deadline: { name: 'late', deadline_time: new Date(123) } });
  assert.throws(() => createDeadlineRunContext({}, { name: 'late', deadlineAt: null }), /no resolved/);
  for (const fn of [
    () => new SyncCallback(null), () => new AsyncCallback(null),
    () => new SyncCallback(() => {}, { kwargs: [] }), () => new AsyncCallback(() => {}, { kwargs: { context: 1 } }),
    () => new SyncCallback(() => {}, { executor: '' }), () => new AsyncCallback(() => {}, { queue: '' }),
    () => DeadlineReference.FIXED_DATETIME(new Date('invalid')),
    () => DeadlineReference.AVERAGE_RUNTIME({ maxRuns: 0 }),
    () => DeadlineReference.AVERAGE_RUNTIME({ maxRuns: 2, minRuns: 3 }),
    () => new DeadlineAlert({ reference: null, intervalMs: 1, callback: sync }),
    () => new DeadlineAlert({ reference: { kind: 'bad' }, intervalMs: 1, callback: sync }),
    () => new DeadlineAlert({ reference: { kind: 'fixed_datetime', datetime: 'bad' }, intervalMs: 1, callback: sync }),
    () => new DeadlineAlert({ reference: { kind: 'average_runtime', maxRuns: 1, minRuns: 2 }, intervalMs: 1, callback: sync }),
    () => new DeadlineAlert({ reference, intervalMs: 0.1, callback: sync }),
    () => new DeadlineAlert({ reference, intervalMs: 1, callback: fn }),
    () => new DeadlineAlert({ name: '', reference, intervalMs: 1, callback: sync }),
    () => normalizeDeadlineAlerts([named, named]), () => normalizeDeadlineAlerts([{}]),
  ]) assert.throws(fn);
});

test('plugin definitions expose immutable metadata and registered macros', () => {
  function twice(value) { return value * 2; }
  const definitions = [
    { name: 'zeta', macros: ['legacy', twice], source: 'package', teamName: 'ops',
      externalViews: [{ title: 'view', options: { enabled: true } }], appBuilderMenuItems: [{ name: 'menu' }],
      flaskBlueprints: ['blueprint'], fastApiApps: [{ name: 'api' }], listeners: ['listener'] },
    { name: 'alpha', macros: { twice } },
  ];
  registerAirflowPluginMacros(definitions);
  assert.equal(getAirflowPluginMacros().alpha.twice(3), 6);
  assert.equal(getAirflowPluginMacros().zeta.twice(4), 8);
  const result = collectAirflowPlugins(definitions, [{ source: 'missing', error: 'unavailable' }]);
  assert.deepEqual(result.plugins.map((plugin) => plugin.name), ['alpha', 'zeta']);
  assert.deepEqual(result.plugins[1].macros, ['legacy', 'twice']);
  assert.equal(result.plugins[1].external_views.length, 2);
  assert.ok(Object.isFrozen(result.plugins[1].external_views[0].options));
  assert.deepEqual(result.importErrors, [{ source: 'missing', error: 'unavailable' }]);
  for (const invalid of [null, [{}], [{ name: 'x' }, { name: 'x' }], [{ name: 'x', macros: 3 }],
    [{ name: 'x', macros: { bad: 3 } }], [{ name: 'x', macros: [3] }]]) {
    assert.throws(() => collectAirflowPlugins(invalid), TypeError);
  }
  assert.throws(() => collectAirflowPlugins([], [null]), /import errors/);
  assert.throws(() => collectAirflowPlugins([{ name: 'x', teamName: 4 }]), /teamName/);
  assert.throws(() => collectAirflowPlugins([{ name: 'x', listeners: 'bad' }]), /array/);
  assert.throws(() => collectAirflowPlugins([{ name: 'x', externalViews: [null] }]), /object/);
  assert.throws(() => registerAirflowPluginMacros([{ name: 'x', macros: [twice, twice] }]), /unique/);
  registerAirflowPluginMacros([]);
});

test('provider configuration validates each extension collection', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airflow-plugin-validation-'));
  try {
    await assert.rejects(loadAirflowPluginsFromConfig('  '), /path/);
    const fields = ['airflowPlugins', 'timetableFactories', 'partitionMapperFactories', 'partitionWindowFactories',
      'yamlDagOperators', 'yamlDagTaskHandlers'];
    for (const field of fields) {
      const filename = join(directory, field + '.mjs');
      await writeFile(filename, 'export const ' + field + ' = null;');
      if (field === 'airflowPlugins') {
        // Null plugin definitions use the default empty collection.
        await loadAirflowPluginsFromConfig(filename);
        const invalid = join(directory, 'invalid-plugins.mjs');
        await writeFile(invalid, 'export const airflowPlugins = {};');
        await assert.rejects(loadAirflowPluginsFromConfig(invalid), /airflowPlugins/);
      } else {
        await assert.rejects(loadAirflowPluginsFromConfig(filename), new RegExp(field));
      }
    }
    const filename = join(directory, 'bad-handler.mjs');
    await writeFile(filename, 'export const yamlDagTaskHandlers = { dag: null };');
    await assert.rejects(loadAirflowPluginsFromConfig(filename), /handlers/);
  } finally {
    registerAirflowPluginMacros([]);
    await rm(directory, { recursive: true, force: true });
  }
});
