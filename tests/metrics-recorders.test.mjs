import assert from 'node:assert/strict';
import { createSocket } from 'node:dgram';
import { once } from 'node:events';
import test from 'node:test';
import {
  CompositeMetricRecorder, createMetricRecorderFromEnvironment, dagTeamMetricAttributes,
  NoopMetricRecorder, OpenTelemetryMetricRecorder, StatsDMetricRecorder,
  teamMetricAttributes, withMetricAttributes,
} from '../dist/metrics.js';

test('StatsD records counters, gauges and timings with each tag format', { timeout: 10_000 }, async () => {
  const server = createSocket('udp4');
  server.bind(0, '127.0.0.1');
  await once(server, 'listening');
  const received = [];
  let complete;
  const done = new Promise((resolve) => { complete = resolve; });
  server.on('message', (message) => {
    received.push(message.toString());
    if (received.length === 12) complete();
  });
  const recorders = ['none', 'datadog', 'influxdb'].map((tagFormat) => new StatsDMetricRecorder({
    port: server.address().port, prefix: 'test', tagFormat,
  }));
  try {
    for (const recorder of recorders) {
      recorder.increment('tasks', 2, { 'team name': 'a,b' });
      recorder.decrement('tasks', 1);
      recorder.gauge('queue', 4);
      recorder.timing('duration', 12);
    }
    await done;
    assert.deepEqual(received.sort(), [
      'test.tasks:2|c', 'test.tasks:-1|c', 'test.queue:4|g', 'test.duration:12|ms',
      'test.tasks:2|c|#team_name:a_b', 'test.tasks:-1|c', 'test.queue:4|g', 'test.duration:12|ms',
      'test.tasks,team\\ name=a\\,b:2|c', 'test.tasks:-1|c', 'test.queue:4|g', 'test.duration:12|ms',
    ].sort());
  } finally {
    for (const recorder of recorders) { recorder.close(); recorder.close(); recorder.increment('ignored'); }
    server.close();
  }
});

test('metric recorders validate names, values, options and attributes', () => {
  for (const options of [
    { host: '' }, { port: 0 }, { port: 65536 }, { prefix: 'bad name' }, { tagFormat: 'other' },
  ]) assert.throws(() => new StatsDMetricRecorder(options));
  const recorders = [
    new StatsDMetricRecorder({ prefix: '' }),
    new OpenTelemetryMetricRecorder({ meterProvider: { getMeter: () => ({
      createUpDownCounter: () => ({ add() {} }),
      createGauge: () => ({ record() {} }),
      createHistogram: () => ({ record() {} }),
    }) } }),
  ];
  for (const recorder of recorders) {
    try {
      assert.throws(() => recorder.increment('bad name'), TypeError);
      assert.throws(() => recorder.increment('valid', -1), RangeError);
      assert.throws(() => recorder.decrement('valid', Infinity), TypeError);
      assert.throws(() => recorder.gauge('valid', NaN), TypeError);
      assert.throws(() => recorder.timing('valid', -1), RangeError);
      assert.throws(() => recorder.increment('valid', 1, []), TypeError);
      assert.throws(() => recorder.increment('valid', 1, { '': 1 }), TypeError);
      assert.throws(() => recorder.increment('valid', 1, { key: Infinity }), TypeError);
      assert.throws(() => recorder.increment('valid', 1, { key: {} }), TypeError);
    } finally { recorder.close(); }
  }
});

test('OpenTelemetry reuses instruments and respects external provider ownership', async () => {
  const calls = [];
  const meter = {
    createUpDownCounter(name) { calls.push(['counter', name]); return { add: (...args) => calls.push(['add', ...args]) }; },
    createGauge(name) { calls.push(['gauge', name]); return { record: (...args) => calls.push(['record', ...args]) }; },
    createHistogram(name, options) {
      calls.push(['histogram', name, options]);
      return { record: (...args) => calls.push(['record', ...args]) };
    },
  };
  const recorder = new OpenTelemetryMetricRecorder({ prefix: 'airflow', meterProvider: {
    getMeter(name) { assert.equal(name, 'airflow-typescript'); return meter; },
    shutdown() { throw new Error('External provider was shut down'); },
  } });
  recorder.increment('tasks', 2, { team: 'ops' });
  recorder.decrement('tasks');
  recorder.gauge('queue', 3);
  recorder.gauge('queue', 4);
  recorder.timing('duration', 10);
  recorder.timing('duration', 20);
  assert.deepEqual(calls, [
    ['counter', 'airflow.tasks'], ['add', 2, { team: 'ops' }], ['add', -1, {}],
    ['gauge', 'airflow.queue'], ['record', 3, {}], ['record', 4, {}],
    ['histogram', 'airflow.duration', { unit: 'ms' }], ['record', 10, {}], ['record', 20, {}],
  ]);
  assert.throws(() => recorder.increment('bad name'), TypeError);
  const unprefixed = new OpenTelemetryMetricRecorder({ prefix: '', meterProvider: { getMeter: () => meter } });
  assert.throws(() => unprefixed.increment('1bad'), TypeError);
  await unprefixed.close();
  await recorder.close();
  await recorder.close();
  recorder.increment('ignored');
  recorder.decrement('ignored');
  recorder.gauge('ignored', 1);
  recorder.timing('ignored', 1);
  assert.equal(calls.length, 9);
});

test('environment configures metric exporters and validates malformed settings', async () => {
  const noop = createMetricRecorderFromEnvironment({});
  assert.ok(noop instanceof NoopMetricRecorder);
  noop.increment('x'); noop.decrement('x'); noop.gauge('x', 1); noop.timing('x', 1); noop.close();
  assert.ok(createMetricRecorderFromEnvironment({ OTEL_METRICS_EXPORTER: 'none', AIRFLOW_TS_OTEL_ON: 'true' }) instanceof NoopMetricRecorder);
  assert.ok(createMetricRecorderFromEnvironment({ OTEL_METRICS_EXPORTER: 'otlp', OTEL_SDK_DISABLED: 'true' }) instanceof NoopMetricRecorder);
  const statsd = createMetricRecorderFromEnvironment({ AIRFLOW_TS_STATSD_ON: 'true' });
  assert.ok(statsd instanceof StatsDMetricRecorder);
  await statsd.close();
  const otel = createMetricRecorderFromEnvironment({ OTEL_METRICS_EXPORTER: 'otlp' });
  assert.ok(otel instanceof OpenTelemetryMetricRecorder);
  await otel.close();
  assert.throws(() => createMetricRecorderFromEnvironment({ AIRFLOW_TS_OTEL_ON: 'yes', OTEL_METRICS_EXPORTER: 'console' }), TypeError);
  assert.throws(() => createMetricRecorderFromEnvironment({ AIRFLOW_TS_STATSD_ON: 'on', AIRFLOW_TS_STATSD_PORT: 'x' }), RangeError);
  assert.throws(() => new OpenTelemetryMetricRecorder({ environment: { OTEL_METRIC_EXPORT_INTERVAL: '0' } }), RangeError);
  assert.throws(() => new OpenTelemetryMetricRecorder({ environment: { OTEL_RESOURCE_ATTRIBUTES: 'bad' } }), TypeError);
  assert.throws(() => new OpenTelemetryMetricRecorder({ environment: { OTEL_EXPORTER_OTLP_HEADERS: '%=x' } }), TypeError);
  assert.throws(() => new OpenTelemetryMetricRecorder({ environment: { OTEL_EXPORTER_OTLP_PROTOCOL: 'bad' } }), TypeError);
  assert.throws(() => new OpenTelemetryMetricRecorder({ serviceName: '', environment: {} }), TypeError);
  for (const protocol of ['http/protobuf', 'http/json', 'grpc']) {
    const recorder = new OpenTelemetryMetricRecorder({ environment: {
      OTEL_EXPORTER_OTLP_PROTOCOL: protocol, OTEL_EXPORTER_OTLP_ENDPOINT: 'http://127.0.0.1:4318/',
      OTEL_EXPORTER_OTLP_HEADERS: 'x-key=hello%20world', OTEL_RESOURCE_ATTRIBUTES: 'region=west',
      OTEL_SERVICE_NAME: 'scheduler',
    } });
    await recorder.close();
  }
  const composite = createMetricRecorderFromEnvironment({
    AIRFLOW_TS_STATSD_ON: '1', AIRFLOW_TS_OTEL_ON: 'true', OTEL_METRICS_EXPORTER: 'otlp',
  });
  assert.ok(composite instanceof CompositeMetricRecorder);
  await composite.close();
  assert.throws(() => new CompositeMetricRecorder([]), TypeError);
});

test('team attributes merge consistently and handle lookup failures', async () => {
  const calls = [];
  const recorder = Object.fromEntries(['increment', 'decrement', 'gauge', 'timing', 'close']
    .map((method) => [method, (...args) => calls.push([method, ...args])]));
  assert.equal(withMetricAttributes(recorder, {}), recorder);
  const tagged = withMetricAttributes(recorder, { team_name: 'finance' });
  tagged.increment('a', 1, { team_name: 'other', region: 'eu' });
  tagged.decrement('b', 2); tagged.gauge('c', 3); tagged.timing('d', 4); tagged.close();
  assert.deepEqual(calls[0], ['increment', 'a', 1, { team_name: 'finance', region: 'eu' }]);
  const old = process.env.AIRFLOW__CORE__MULTI_TEAM;
  process.env.AIRFLOW__CORE__MULTI_TEAM = 'true';
  try {
    assert.deepEqual(teamMetricAttributes('finance'), { team_name: 'finance' });
    assert.deepEqual(teamMetricAttributes(null), {});
    assert.deepEqual(await dagTeamMetricAttributes({ getDagTeamName: async () => 'ops' }, 'dag'), { team_name: 'ops' });
    assert.deepEqual(await dagTeamMetricAttributes({ getDagTeamName: async () => { throw Error('unavailable'); } }, 'dag'), {});
  } finally {
    if (old === undefined) delete process.env.AIRFLOW__CORE__MULTI_TEAM;
    else process.env.AIRFLOW__CORE__MULTI_TEAM = old;
  }
});
