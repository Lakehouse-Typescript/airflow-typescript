import assert from 'node:assert/strict';
import { Socket } from 'node:dgram';
import { createServer } from 'node:http';
import test from 'node:test';
import { OpenTelemetryMetricRecorder, StatsDMetricRecorder } from '../dist/metrics.js';

test('OTLP metrics use their specific endpoint and export resource attributes', { timeout: 15_000 }, async () => {
  const requests = [];
  const server = createServer(async (request, response) => {
    let body = '';
    for await (const chunk of request) body += chunk;
    requests.push({ path: request.url, region: request.headers['x-region'], body: JSON.parse(body) });
    response.writeHead(200, { 'content-type': 'application/json' }).end('{}');
  });
  await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
  const endpoint = 'http://127.0.0.1:' + server.address().port + '/custom';
  const recorder = new OpenTelemetryMetricRecorder({ exportIntervalMs: 60_000, exportTimeoutMs: 2_000,
    environment: { OTEL_EXPORTER_OTLP_METRICS_PROTOCOL: 'http/json', OTEL_EXPORTER_OTLP_METRICS_ENDPOINT: endpoint,
      OTEL_EXPORTER_OTLP_ENDPOINT: 'http://127.0.0.1:1', OTEL_EXPORTER_OTLP_METRICS_HEADERS: 'x-region=west',
      OTEL_RESOURCE_ATTRIBUTES: 'service.name=scheduler,region=west' } });
  try {
    recorder.increment('tasks', 2);
    recorder.timing('duration', 12);
    await recorder.close();
    assert.equal(requests.length, 1);
    assert.equal(requests[0].path, '/custom');
    assert.equal(requests[0].region, 'west');
    const body = JSON.stringify(requests[0].body);
    for (const value of ['scheduler', 'region', 'airflow.tasks', 'airflow.duration']) assert.ok(body.includes(value));
  } finally {
    await recorder.close();
    server.closeAllConnections();
    await new Promise((resolve) => server.close(resolve));
  }
});

test('metric configuration reports malformed encoded keys and values', () => {
  for (const value of [' =value', 'key=%XX', 'key=value,']) {
    assert.throws(() => new OpenTelemetryMetricRecorder({ environment: { OTEL_EXPORTER_OTLP_HEADERS: value } }), /headers/);
    assert.throws(() => new OpenTelemetryMetricRecorder({ environment: { OTEL_RESOURCE_ATTRIBUTES: value } }), /RESOURCE_ATTRIBUTES/);
  }
});

test('metric export intervals and timeouts accept positive environment values', async () => {
  const environment = { OTEL_METRIC_EXPORT_INTERVAL: '60000', OTEL_METRIC_EXPORT_TIMEOUT: '2000',
    OTEL_EXPORTER_OTLP_METRICS_TIMEOUT: '1500' };
  const recorder = new OpenTelemetryMetricRecorder({ environment });
  await recorder.close();
  for (const name of Object.keys(environment)) {
    assert.throws(() => new OpenTelemetryMetricRecorder({ environment: { ...environment, [name]: '0' } }),
      /positive safe integer/);
  }
});

test('StatsD reports delivery errors through its default reporter', (t) => {
  const messages = [];
  t.mock.method(console, 'error', (message) => messages.push(message));
  t.mock.method(Socket.prototype, 'send', () => { throw new Error('unavailable'); });
  const recorder = new StatsDMetricRecorder();
  recorder.increment('tasks');
  recorder.close();
  assert.ok(messages.some((message) => message.includes('unavailable')));
});
