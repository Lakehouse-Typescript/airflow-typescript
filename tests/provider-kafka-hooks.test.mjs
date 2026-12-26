import assert from 'node:assert/strict';
import test from 'node:test';
import { Admin, Consumer, Producer } from '@platformatic/kafka';
import { runWithTaskContext } from '../dist/context.js';
import { KafkaHook, kafkaConnectionTestProvider } from '../providers/kafka/dist/index.js';

function connection(overrides = {}) {
  return {
    id: 'kafka', type: 'kafka', host: 'localhost', port: null, login: null,
    password: null, schema: null, extra: null, ...overrides,
  };
}

function withConnection(value, action) {
  return runWithTaskContext({ client: {
    async getConnectionOrThrow(id) {
      if (id !== value.id) throw new Error('Connection not found: ' + id);
      return value;
    },
  } }, action);
}

test('Kafka hooks scope producers, consumers and admins and publish messages', async (t) => {
  const calls = [];
  t.mock.method(Producer.prototype, 'send', async (request) => { calls.push(['send', request]); return ['sent']; });
  t.mock.method(Producer.prototype, 'close', async (force) => { calls.push(['producer.close', force]); });
  t.mock.method(Consumer.prototype, 'close', async (force) => { calls.push(['consumer.close', force]); });
  t.mock.method(Admin.prototype, 'close', async () => { calls.push(['admin.close']); });
  t.mock.method(Admin.prototype, 'metadata', async (request) => { calls.push(['metadata', request]); return {}; });
  const value = connection({ extra: { 'bootstrap.servers': 'one:9092,[::1]:9093', 'client.id': 'reports' } });
  await withConnection(value, async () => {
    const hook = new KafkaHook({ kafkaConnId: value.id, connectionTimeoutMs: 100, requestTimeoutMs: 200 });
    assert.deepEqual(await hook.send('events', [{ value: 'hello' }]), ['sent']);
    assert.equal(await hook.withConsumer('workers', (consumer) => consumer.groupId), 'workers');
    assert.equal(await hook.withAdmin(() => 'ready'), 'ready');
    await assert.rejects(hook.withProducer(() => { throw new Error('action failed'); }), /action failed/);
    await assert.rejects(hook.withConsumer('', () => null), /group ID/);
    await assert.rejects(hook.withAdmin(null), /action/);
    await assert.rejects(hook.send('events', []), /messages/);
    await assert.rejects(hook.send('', [{ value: 'x' }]), /topic/);
  });
  assert.deepEqual(calls[0], ['send', { messages: [{ value: 'hello', topic: 'events' }] }]);
  assert.ok(calls.some(([name]) => name === 'consumer.close'));
  assert.ok(calls.some(([name]) => name === 'admin.close'));
  assert.match(await kafkaConnectionTestProvider.testConnection(value), /succeeded/);
  await assert.rejects(kafkaConnectionTestProvider.testConnection(value, { signal: AbortSignal.abort() }), /aborted/);
});

test('Kafka validates broker, TLS, SASL and timeout settings', async (t) => {
  t.mock.method(Admin.prototype, 'close', async () => {});
  const hook = new KafkaHook({ kafkaConnId: 'kafka' });
  const valid = [
    { 'bootstrap.servers': ['one:9092', { host: 'two', port: 9093 }], 'security.protocol': 'SSL' },
    { 'bootstrap.servers': '::1', 'security.protocol': 'SASL_SSL', 'sasl.mechanism': 'PLAIN',
      'sasl.username': 'user', 'sasl.password': 'pass', tls: { rejectUnauthorized: true } },
    { 'security.protocol': 'SASL_PLAINTEXT', 'sasl.mechanism': 'SCRAM-SHA-256', 'sasl.username': 'user', 'sasl.password': 'pass' },
    { 'security.protocol': 'SASL_SSL', 'sasl.mechanism': 'OAUTHBEARER', 'sasl.oauthbearer.token': 'token' },
    { 'security.protocol': 'PLAINTEXT', ssl: false, 'connect.timeout.ms': '100' },
  ];
  for (const extra of valid) {
    await withConnection(connection({ extra }), async () => assert.equal(await hook.withAdmin(() => true), true));
  }
  const invalid = [
    { type: 'redis' }, { host: '' }, { port: 0 }, { extra: { 'bootstrap.servers': [] } },
    { extra: { 'bootstrap.servers': 42 } }, { extra: { 'bootstrap.servers': [{ host: '' }] } },
    { extra: { 'client.id': '' } },
    { extra: { 'bootstrap.servers': [null] } }, { extra: { 'bootstrap.servers': 'bad:' } },
    { extra: { 'bootstrap.servers': '[broken' } }, { extra: { 'security.protocol': 'UNKNOWN' } },
    { extra: { 'security.protocol': 'SASL_SSL' } },
    { extra: { 'security.protocol': 'SSL', ssl: false } },
    { extra: { 'security.protocol': 'PLAINTEXT', tls: true } },
    { extra: { 'security.protocol': 'PLAINTEXT', 'sasl.mechanism': 'PLAIN', 'sasl.username': 'u', 'sasl.password': 'p' } },
    { extra: { 'security.protocol': 'SASL_SSL', 'sasl.mechanism': 'PLAIN', 'sasl.username': 'u', 'sasl.password': 42 } },
    { extra: { 'sasl.mechanism': 'PLAIN', 'sasl.username': 'u', 'sasl.password': 'p' } },
    { extra: { 'security.protocol': 'SASL_SSL', 'sasl.mechanism': 'PLAIN', 'sasl.username': 'u' } },
    { extra: { 'security.protocol': 'SASL_SSL', 'sasl.mechanism': 'GSSAPI' } },
    { extra: { 'security.protocol': 'SASL_SSL', 'sasl.mechanism': 'OAUTHBEARER' } },
    { extra: { 'security.protocol': 'SASL_SSL', 'sasl.mechanism': 'UNKNOWN' } },
    { extra: { tls: 'yes' } }, { extra: { 'request.timeout.ms': -1 } },
  ];
  for (const overrides of invalid) {
    await withConnection(connection(overrides), async () => assert.rejects(hook.createAdmin()));
  }
  for (const options of [{ kafkaConnId: '' }, { kafkaConnId: 'x'.repeat(251) }, { clientId: '' }, { requestTimeoutMs: 0 }, { clientOptions: [] }]) {
    assert.throws(() => new KafkaHook(options));
  }
});

test('Kafka consumers resume committed offsets and honor stream overrides', async (t) => {
  const calls = [];
  t.mock.method(Consumer.prototype, 'consume', (options, callback) => {
    calls.push(options);
    if (callback) return callback(null, 'batch');
    return Promise.resolve('stream');
  });
  t.mock.method(Consumer.prototype, 'close', async () => {});
  await withConnection(connection(), async () => {
    const hook = new KafkaHook({ kafkaConnId: 'kafka' });
    const options = Object.freeze({ topics: ['orders'] });
    await hook.withConsumer('workers', async (consumer) => {
      assert.equal(await consumer.consume(options), 'stream');
      await consumer.consume({ ...options, fallbackMode: 'latest' });
    });
    const consumer = await hook.createConsumer('tail');
    try {
      const result = await new Promise((resolve, reject) => consumer.consume(
        { ...options, batch: true, mode: 'latest', fallbackMode: 'fail' },
        (error, batch) => error ? reject(error) : resolve(batch),
      ));
      assert.equal(result, 'batch');
    } finally {
      await consumer.close(true);
    }
    assert.deepEqual(calls, [
      { ...options, mode: 'committed', fallbackMode: 'earliest' },
      { ...options, mode: 'committed', fallbackMode: 'latest' },
      { ...options, batch: true, mode: 'latest', fallbackMode: 'fail' },
    ]);
  });
});
