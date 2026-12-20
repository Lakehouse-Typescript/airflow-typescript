import assert from 'node:assert/strict';
import test from 'node:test';
import { NEVER_EXPIRE } from '../dist/index.js';
import {
  ConnectionNotFoundError, createTaskClient, getConnectionFromEnvironment,
  getVariableFromEnvironment, VariableNotFoundError,
} from '../dist/task-client.js';

test('environment resources report missing values and validate connection definitions', async () => {
  const environment = {
    AIRFLOW_VAR_REGION: 'eu',
    AIRFLOW_CONN_WAREHOUSE: JSON.stringify({
      conn_type: 'postgres', host: 'db', port: 5432, extra: { ssl: true },
    }),
  };
  const reads = [];
  const client = createTaskClient(undefined, environment, undefined, (resource) => reads.push(resource));
  assert.equal(await client.getVariableOrThrow('region'), 'eu');
  assert.equal(await client.getVariable('absent'), null);
  await assert.rejects(client.getVariableOrThrow('absent'), VariableNotFoundError);
  const connection = await client.getConnectionOrThrow('warehouse');
  assert.equal(connection.type, 'postgres');
  assert.equal(connection.port, 5432);
  assert.deepEqual(connection.extra, { ssl: true });
  await assert.rejects(client.getConnectionOrThrow('absent'), ConnectionNotFoundError);
  assert.deepEqual(reads.map((entry) => entry.kind), ['variable', 'connection']);
  assert.equal(getVariableFromEnvironment('region', { AIRFLOW_VAR__TEAM___REGION: 'us', ...environment }, 'team'), 'us');
  assert.equal(getVariableFromEnvironment('_hidden___region', environment), undefined);
  assert.throws(() => getVariableFromEnvironment(' ', environment), TypeError);

  const parse = (value) => getConnectionFromEnvironment('warehouse', { AIRFLOW_CONN_WAREHOUSE: value });
  assert.deepEqual(parse('postgres://user:p%40ss@db:5432/app?sslmode=require'), {
    id: 'warehouse', type: 'postgres', description: null, host: 'db', schema: 'app',
    login: 'user', password: 'p@ss', port: 5432, extra: { sslmode: 'require' },
  });
  assert.equal(parse('sqlite://?__extra__=null').extra, null);
  for (const value of ['not a uri', 'postgres://db/?__extra__=%5B%5D',
    'sqlite://database#first\nsecond', '{"host":42}', '{"port":1.5}', '{"extra":[]}']) {
    assert.throws(() => parse(value), /connection environment value.*invalid/i);
  }
  await assert.rejects(client.setVariable('region', 1), TypeError);
  await assert.rejects(client.setVariable('region', 'us'), /metadata-backed/);
  await assert.rejects(client.deleteVariable('region'), /metadata-backed/);
});

test('task clients validate scoped operations before accessing a runtime', async () => {
  const client = createTaskClient(undefined, {});
  for (const options of [null, undefined, 'key']) {
    await assert.rejects(client.getXCom(options), /XCom options must be an object/);
    await assert.rejects(client.setXCom(options), /XCom options must be an object/);
  }
  const taskState = client.taskStateStore;
  const assetState = client.assetStateStore;
  for (const operation of [
    () => taskState.get('key'), () => taskState.has('key'), () => taskState.set('key', 1),
    () => taskState.delete('key'), () => taskState.clear(),
    () => assetState.get('file://orders', 'key'), () => assetState.has('file://orders', 'key'),
    () => assetState.set('file://orders', 'key', 1), () => assetState.delete('file://orders', 'key'),
    () => assetState.clear('file://orders'),
  ]) await assert.rejects(operation(), /task-scoped runtime/);
  await assert.rejects(taskState.get(1), TypeError);
  await assert.rejects(taskState.get(''), RangeError);
  await assert.rejects(assetState.get({}, 'key'), /name or URI/);
  await assert.rejects(assetState.get(' ', 'key'), /non-empty/);
  await assert.rejects(assetState.get('file://orders', ''), /keys/);
  await assert.rejects(client.getXCom({ key: 'key' }), /context is unavailable/);
  await assert.rejects(client.setXCom({ key: 'key', value: 1 }), /context is unavailable/);
  await assert.rejects(client.getExternalTaskStates({ dagId: 'source', logicalDates: ['2026-01-01'] }), /metadata-backed/);
  await assert.rejects(client.getDagRunState({ dagId: 'source', runId: 'run' }), /metadata-backed/);
  await assert.rejects(client.triggerDagRun({
    dagId: 'source', runId: 'run', logicalDate: null, runAfter: '2026-01-01T00:00:00Z',
    conf: {}, resetDagRun: false, failWhenDagIsPaused: true,
  }), /metadata-backed/);
});

test('scoped client fallbacks preserve state, retention and XCom coordinates', async () => {
  const scope = { dagId: 'dag', runId: 'run', taskId: 'task', mapIndex: 2 };
  const calls = [];
  const runtime = {
    async getTaskStateStoreValue(_scope, key) { return { exists: key === 'present', value: 4 }; },
    async getAssetStateStoreValue(_scope, _asset, key) { return { exists: key === 'present', value: 5 }; },
    async setTaskStateStoreValue(...args) { calls.push(args); },
    async setAssetStateStoreValue(...args) { calls.push(args); },
  };
  const access = {
    scope,
    async getXCom(request) { calls.push(request); return 'value'; },
    async setXCom(request) { calls.push(request); },
  };
  const client = createTaskClient(runtime, {}, access);
  assert.equal(await client.taskStateStore.has('present'), true);
  assert.equal(await client.taskStateStore.has('missing'), false);
  assert.equal(await client.assetStateStore.has({ name: 'orders' }, 'present'), true);
  assert.equal(await client.assetStateStore.get({ uri: 'file://orders' }, 'missing', 'default'), 'default');
  const value = { count: 1 };
  await client.taskStateStore.set('default', value);
  await client.taskStateStore.set('forever', value, { retention: NEVER_EXPIRE });
  await client.taskStateStore.set('timed', value, { retention: 30 });
  value.count = 2;
  assert.deepEqual(calls[0], [scope, 'default', { count: 1 }, 'default']);
  assert.equal(calls[1][3], null);
  assert.ok(Date.parse(calls[2][3]) > Date.now());
  for (const retention of [-1, Infinity, 1e30]) {
    await assert.rejects(client.taskStateStore.set('invalid', 1, { retention }), RangeError);
  }
  await client.assetStateStore.set({ name: 'orders' }, 'key', value);
  assert.deepEqual(calls[3], [scope, { kind: 'name', value: 'orders' }, 'key', { count: 2 }]);
  assert.equal(await client.getXCom({ key: 'key', mapIndex: null, includePriorDates: true }), 'value');
  assert.equal(calls[4].mapIndex, null);
  assert.equal(calls[4].includePriorDates, true);
  await client.setXCom({ key: 'key', value: 3, regionId: 'loop', regionIndex: 1 });
  assert.equal(calls[5].regionIndex, 1);
  await assert.rejects(client.getXCom({ key: 'key', includePriorDates: 'yes' }), TypeError);
  await assert.rejects(client.getXCom({ key: 'key', regionId: '', regionIndex: 1 }), TypeError);
  await assert.rejects(client.setXCom({ key: 'key', value: 1, regionId: 'loop', regionIndex: 0 }), RangeError);
  await assert.rejects(client.setXCom({ key: '', value: 1 }), TypeError);
  await assert.rejects(createTaskClient(runtime, {}, { scope }).getXCom({ key: 'key' }), /task-scoped runtime/);
  await assert.rejects(createTaskClient(runtime, {}, { scope }).setXCom({ key: 'key', value: 1 }), /task-scoped runtime/);
});
