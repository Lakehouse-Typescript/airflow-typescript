import assert from 'node:assert/strict';
import { once } from 'node:events';
import { createServer } from 'node:http';
import test from 'node:test';
import { HttpResponseError, httpYamlDagOperators } from '../providers/http/dist/index.js';

test('HTTP YAML operators send requests, poll and resume deferred work', async () => {
  const requests = [];
  let status = 200;
  const server = createServer(async (request, response) => {
    let body = '';
    for await (const chunk of request) body += chunk;
    requests.push({ url: request.url, method: request.method, headers: request.headers, body });
    response.writeHead(status);
    response.end('response');
  });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  const connection = { id: 'http_default', type: 'http', host: '127.0.0.1', schema: 'http',
    port: server.address().port, login: 'user', password: 'pass', extra: { headers: { 'x-default': 'yes' } } };
  const client = { async getConnectionOrThrow(id) { assert.equal(id, connection.id); return connection; } };
  const context = { client, taskInstance: { startDate: new Date() }, taskId: 'http' };
  const operator = httpYamlDagOperators.HttpOperator;
  const sensor = httpYamlDagOperators.HttpSensor;
  try {
    const get = operator.create('get', {}, { method: 'GET', deferrable: false, request_kwargs: { params: { page: 2 } } });
    assert.equal(await get.invokeWithArguments(context, { endpoint: 'items', data: { tag: ['a', 'b'] }, headers: { 'x-test': 'ok' } }), 'response');
    assert.equal(requests.at(-1).url, '/items?tag=a&tag=b&page=2');
    assert.equal(requests.at(-1).headers.authorization, 'Basic ' + Buffer.from('user:pass').toString('base64'));
    assert.equal(requests.at(-1).headers['x-test'], 'ok');
    const post = operator.create('post', {}, { deferrable: false, request_kwargs: { json: { value: 3 } },
      extra_options: { timeout: 2, allow_redirects: false } });
    await post.invokeWithArguments(context, { endpoint: 'items' });
    assert.equal(requests.at(-1).body, '{"value":3}');
    assert.equal(requests.at(-1).headers['content-type'], 'application/json');
    await post.invokeWithArguments(context, { endpoint: 'items', data: { a: 1, b: true } });
    assert.equal(requests.at(-1).body, 'a=1&b=true');

    const poke = sensor.create('sensor', {}, { deferrable: false });
    assert.equal(await poke.invokeWithArguments(context, { endpoint: 'ready' }), true);
    status = 404;
    assert.equal(await poke.invokeWithArguments(context, { endpoint: 'ready' }), false);
    status = 500;
    await assert.rejects(poke.invokeWithArguments(context, { endpoint: 'ready' }), HttpResponseError);

    const deferred = operator.create('deferred', {}, { method: 'GET', deferrable: true });
    let specification;
    const deferring = { ...context, defer(spec) { specification = spec; throw new Error('deferred'); } };
    await assert.rejects(deferred.invokeWithArguments(deferring, { endpoint: 'ready' }), /deferred/);
    status = 200;
    const trigger = operator.triggerFactories[specification.type](specification.args, client);
    const event = await trigger.run(new AbortController().signal);
    assert.equal(event.body, 'response');
    assert.equal(await deferred.invokeWithArguments({ ...context, triggerEvent: event }, {}), 'response');
    await assert.rejects(deferred.invokeWithArguments({ ...context, triggerEvent: {} }, {}), /unexpected trigger/);

    const asyncSensor = sensor.create('async', {}, { deferrable: true, poke_interval: 0.001, timeout: 2 });
    status = 404;
    await assert.rejects(asyncSensor.invokeWithArguments(deferring, { endpoint: 'ready' }), /deferred/);
    const poll = sensor.triggerFactories[specification.type](specification.args, client);
    status = 200;
    const signal = new AbortController().signal;
    assert.equal((await poll.run(signal)).status, 'success');
    assert.equal(await asyncSensor.invokeWithArguments({ ...context, triggerEvent: { type: specification.type, status: 'success' } }, {}), true);
  } finally { await new Promise((resolve) => server.close(resolve)); }
});

test('HTTP YAML settings reject invalid values', () => {
  for (const settings of [
    { deferrable: 'yes' }, { method: 'bad method' }, { extra_options: { unknown: true } },
    { request_kwargs: { json: {} }, method: 'GET' }, { log_response: 'yes' },
    { extra_options: { timeout: -1 } }, { warn_on_non_idempotent: 'yes' },
  ]) assert.throws(() => httpYamlDagOperators.HttpOperator.create('x', {}, settings));
  for (const settings of [
    { response_error_codes_allowlist: ['200'] }, { mode: 'invalid' }, { soft_fail: 'yes' }, { poke_interval: 0 },
  ]) assert.throws(() => httpYamlDagOperators.HttpSensor.create('x', {}, settings));
});

test('HTTP YAML sensors preserve scheduling and failure options', () => {
  const task = httpYamlDagOperators.HttpSensor.create('configured', {}, {
    mode: 'reschedule', poke_interval: 2, timeout: 10, max_wait: 4,
    soft_fail: true, silent_fail: true, never_fail: false, exponential_backoff: true,
  });
  assert.equal(task.sensorOptions.mode, 'reschedule');
  assert.equal(task.sensorOptions.pokeIntervalMs, 2_000);
  assert.equal(task.sensorOptions.timeoutMs, 10_000);
  assert.equal(task.sensorOptions.maxWaitMs, 4_000);
  assert.equal(task.sensorOptions.softFail, true);
  assert.equal(task.sensorOptions.silentFail, true);
  assert.equal(task.sensorOptions.neverFail, false);
  assert.equal(task.sensorOptions.exponentialBackoff, true);
});
