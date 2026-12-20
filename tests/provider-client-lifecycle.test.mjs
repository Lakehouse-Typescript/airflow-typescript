import assert from 'node:assert/strict';
import { Admin } from '@platformatic/kafka';
import test from 'node:test';
import { runWithTaskContext } from '../dist/context.js';
import { KafkaHook, kafkaConnectionTestProvider } from '../providers/kafka/dist/index.js';
import { S3Hook } from '../providers/s3/dist/index.js';

function connection(type, extra = null) {
  return { id: 'provider', type, host: 'localhost', port: null, login: null, password: null, schema: null, extra };
}

test('Kafka closes connection tests on cancellation and preserves the operation error', async (t) => {
  let metadata = async () => ({});
  let close = async () => {};
  let closes = 0;
  t.mock.method(Admin.prototype, 'metadata', () => metadata());
  t.mock.method(Admin.prototype, 'close', async () => { closes++; await close(); });
  const value = connection('kafka');
  const controller = new AbortController();
  let finish;
  metadata = () => new Promise((resolve) => { finish = resolve; });
  const pending = kafkaConnectionTestProvider.testConnection(value, { signal: controller.signal });
  controller.abort();
  await assert.rejects(pending, /aborted/);
  assert.equal(closes, 1);
  finish({});

  close = async () => { throw new Error('close failed'); };
  metadata = async () => ({});
  await assert.rejects(kafkaConnectionTestProvider.testConnection(value), /close failed/);
  metadata = async () => { throw new Error('metadata unavailable'); };
  await assert.rejects(kafkaConnectionTestProvider.testConnection(value), /metadata unavailable/);
  await runWithTaskContext({ client: { async getConnectionOrThrow() { return value; } } }, async () => {
    const hook = new KafkaHook({ kafkaConnId: value.id });
    await assert.rejects(hook.withAdmin(() => 1), (error) =>
      /admin client close failed/.test(error.message) && error.cause?.message === 'close failed');
    await assert.rejects(hook.withAdmin(() => { throw new Error('action failed'); }), /action failed/);
  });
});

test('S3 supports an unconfigured connection and explicit buckets', async () => {
  await runWithTaskContext({ client: { async getConnection() { return null; } } }, async () => {
    const hook = new S3Hook({ awsConnId: 'optional' });
    try {
      const client = await hook.getConnection();
      let request;
      client.send = async (command) => { request = command.input; return {}; };
      await assert.rejects(hook.getObject('report'), /bucket name is required/);
      await hook.getObject('report', 'reports');
      assert.deepEqual(request, { Bucket: 'reports', Key: 'report' });
    } finally { await hook.close(); }
  });
});

test('S3 accepts virtual addressing and retries after configuration changes', async () => {
  const value = connection('aws', { config_kwargs: { s3: { addressing_style: 'invalid' } } });
  await runWithTaskContext({ client: { async getConnection() { return value; } } }, async () => {
    const hook = new S3Hook({ awsConnId: value.id });
    try {
      await assert.rejects(hook.getConnection(), /addressing_style/);
      value.extra = { config_kwargs: { s3: { addressing_style: 'virtual' } }, service_config: {} };
      const client = await hook.getConnection();
      assert.equal(await client.config.forcePathStyle, false);
      await assert.rejects(hook.getObject('report'), /bucket name is required/);
    } finally { await hook.close(); }
  });
});
