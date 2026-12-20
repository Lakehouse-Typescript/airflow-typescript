import assert from 'node:assert/strict';
import { Socket } from 'node:dgram';
import test from 'node:test';
import { MeterProvider } from '@opentelemetry/sdk-metrics';
import { CompositeMetricRecorder, OpenTelemetryMetricRecorder, StatsDMetricRecorder } from '../dist/metrics.js';

test('composite metrics forward every instrument and close each recorder', async () => {
  const calls = [];
  const recorders = ['first', 'second'].map((id) => Object.fromEntries(
    ['increment', 'decrement', 'gauge', 'timing', 'close'].map((method) =>
      [method, async (...args) => { calls.push([id, method, ...args]); }]),
  ));
  const recorder = new CompositeMetricRecorder(recorders);
  recorder.increment('count', 2, { team: 'ops' });
  recorder.decrement('count');
  recorder.gauge('queue', 4);
  recorder.timing('duration', 5);
  await recorder.close();
  assert.deepEqual(calls.filter(([id]) => id === 'first').map(([, ...args]) => args),
    calls.filter(([id]) => id === 'second').map(([, ...args]) => args));
  assert.deepEqual(calls.slice(0, 2), [
    ['first', 'increment', 'count', 2, { team: 'ops' }], ['second', 'increment', 'count', 2, { team: 'ops' }],
  ]);
});

test('metric delivery and shutdown errors stay isolated from the caller', async (t) => {
  const errors = [];
  const send = t.mock.method(Socket.prototype, 'send', () => { throw 'transport unavailable'; });
  const statsd = new StatsDMetricRecorder({ onError: (error) => { errors.push(error.message); throw new Error('reporter failed'); } });
  try {
    assert.doesNotThrow(() => statsd.increment('tasks'));
    assert.deepEqual(errors, ['transport unavailable']);
  } finally {
    send.mock.restore();
    statsd.close();
  }

  let provider;
  const shutdown = MeterProvider.prototype.shutdown;
  const failingShutdown = t.mock.method(MeterProvider.prototype, 'shutdown', function () {
    provider = this;
    throw new Error('shutdown unavailable');
  });
  const otel = new OpenTelemetryMetricRecorder({ environment: {}, onError: (error) => {
    errors.push(error.message);
    throw new Error('reporter failed');
  } });
  try {
    await assert.doesNotReject(otel.close());
    assert.ok(errors.includes('shutdown unavailable'));
    await otel.close();
  } finally {
    failingShutdown.mock.restore();
    if (provider !== undefined) await shutdown.call(provider);
  }
});

test('StatsD reports asynchronous send and close failures', async (t) => {
  const errors = [];
  t.mock.method(Socket.prototype, 'send', (_message, _port, _host, callback) =>
    queueMicrotask(() => callback(new Error('send failed'))));
  t.mock.method(Socket.prototype, 'close', () => { throw new Error('close failed'); });
  const recorder = new StatsDMetricRecorder({ onError: (error) => errors.push(error.message) });
  recorder.increment('tasks');
  await Promise.resolve();
  recorder.close();
  recorder.close();
  assert.deepEqual(errors, ['send failed', 'close failed']);
});

test('OpenTelemetry reports shutdown errors by default', async (t) => {
  const messages = [];
  let provider;
  const shutdown = MeterProvider.prototype.shutdown;
  const failure = t.mock.method(MeterProvider.prototype, 'shutdown', function () {
    provider = this;
    throw new Error('shutdown failed');
  });
  t.mock.method(console, 'error', (message) => messages.push(message));
  const recorder = new OpenTelemetryMetricRecorder({ environment: {} });
  try {
    await recorder.close();
    assert.deepEqual(messages, ['OpenTelemetry metric shutdown failed: shutdown failed']);
  } finally {
    failure.mock.restore();
    if (provider !== undefined) await shutdown.call(provider);
  }
});
