import assert from 'node:assert/strict';
import test from 'node:test';
import { HttpHook, HttpResponseError, httpConnectionTestProvider, httpYamlDagOperators } from '../providers/http/dist/index.js';

const connection = (host = 'localhost') => ({ id: 'http_default', type: 'http', host, schema: 'http',
  port: null, login: null, password: null, extra: null });

test('HTTP hooks validate request options and format IPv6 and path hosts', async () => {
  const urls = [];
  const fetch = async (url) => { urls.push(url); return new Response('ok'); };
  for (const [host, expected] of [['::1', 'http://[::1]/items'], ['[::1]', 'http://[::1]/items'],
    ['localhost/api', 'http://localhost/api/items']]) {
    const hook = new HttpHook({ connection: connection(host), fetch });
    await hook.run('items');
    assert.equal(urls.at(-1), expected);
  }
  const hook = new HttpHook({ connection: connection(), fetch });
  await assert.rejects(hook.run(null), /endpoint/);
  for (const options of [null, [], 'invalid', { checkResponse: 'yes' }]) {
    await assert.rejects(hook.run('', options), /options|checkResponse/);
  }
});

test('HTTP YAML validates settings and reports invalid runtime arguments', async (t) => {
  const operator = httpYamlDagOperators.HttpOperator;
  const sensor = httpYamlDagOperators.HttpSensor;
  for (const settings of [{ extra_options: { check_response: 'yes' } }, { extra_options: { allow_redirects: 1 } },
    { extra_options: { timeout: 3_000_000 } }, { extra_options: [] }, { request_kwargs: { unknown: 1 } }]) {
    assert.throws(() => operator.create('invalid', {}, settings));
  }
  assert.throws(() => sensor.create('invalid', {}, { mode: 'reschedule', max_wait: 0 }), /max_wait/);
  const requests = [];
  t.mock.method(globalThis, 'fetch', async (url, options) => { requests.push({ url, options }); return new Response('ok'); });
  const context = { client: { getConnectionOrThrow: async () => connection() } };
  const get = operator.create('get', {}, { method: 'GET', deferrable: false });
  for (const args of [{ http_conn_id: 2 }, { endpoint: 2 }, { headers: { 'x-value': 2 } },
    { data: { nested: { value: 1 } } }]) {
    await assert.rejects(get.invokeWithArguments(context, args), /must|contain/);
  }
  assert.equal(await get.invokeWithArguments(context, { endpoint: 'items', data: { skip: null, count: 0 } }), 'ok');
  assert.equal(requests[0].url, 'http://localhost/items?count=0');
  const warning = t.mock.method(console, 'warn', () => {});
  const deferred = operator.create('deferred', {}, { method: 'POST', deferrable: true });
  await assert.rejects(deferred.invokeWithArguments({ ...context, defer() { throw new Error('deferred'); } }, {}), /deferred/);
  assert.equal(warning.mock.callCount(), 1);
});

test('HTTP connection tests preserve unsuccessful response status', async (t) => {
  t.mock.method(globalThis, 'fetch', async () => new Response('unavailable', { status: 503, statusText: 'Unavailable' }));
  await assert.rejects(httpConnectionTestProvider.testConnection(connection()),
    (error) => error instanceof HttpResponseError && error.status === 503 && error.statusText === 'Unavailable');
});

test('HTTP request triggers validate persisted arguments and client availability', () => {
  const factory = httpYamlDagOperators.HttpOperator.triggerFactories['airflow_typescript.http_request'];
  for (const [args, client] of [
    [{ arguments: {}, configuration: {} }, undefined],
    [{ arguments: null, configuration: {} }, {}],
    [{ arguments: {}, configuration: [] }, {}],
  ]) assert.throws(() => factory(args, client), /Invalid HTTP request trigger arguments/);
});
