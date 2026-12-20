import assert from 'node:assert/strict';
import test from 'node:test';
import { BigQuery } from '@google-cloud/bigquery';
import { Storage } from '@google-cloud/storage';
import { MongoClient } from 'mongodb';
import { bigqueryConnectionTestProvider } from '../providers/bigquery/dist/index.js';
import { gcsConnectionTestProvider } from '../providers/gcs/dist/index.js';
import { mongoConnectionTestProvider } from '../providers/mongo/dist/index.js';

const connection = (type, extra = null) => ({
  id: 'example', type, host: 'localhost', port: null, login: null, password: null, schema: null, extra,
});

test('MongoDB probes close the client after success, failure and cancellation', { timeout: 15_000 }, async (t) => {
  const calls = [];
  let failure, entered, stalled = false;
  t.mock.method(MongoClient.prototype, 'connect', async function () {
    calls.push('connect');
    entered?.();
    if (stalled) return await new Promise(() => {});
    return this;
  });
  t.mock.method(MongoClient.prototype, 'db', () => ({ async command(command) {
    calls.push(command);
    if (failure) throw failure;
  } }));
  t.mock.method(MongoClient.prototype, 'close', async () => { calls.push('close'); });
  const probe = (options) => mongoConnectionTestProvider.testConnection(connection('mongo'), options);
  assert.match(await probe(), /succeeded/);
  failure = new Error('Ping unavailable');
  await assert.rejects(probe({ signal: new AbortController().signal }), (error) => error === failure);
  failure = undefined;
  stalled = true;
  const connecting = new Promise((resolve) => { entered = resolve; });
  const controller = new AbortController();
  const pending = probe({ signal: controller.signal });
  await connecting;
  controller.abort();
  await assert.rejects(pending, /aborted/);
  await assert.rejects(probe({ signal: controller.signal }), /aborted/);
  assert.deepEqual(calls, ['connect', { ping: 1 }, 'close', 'connect', { ping: 1 }, 'close', 'connect', 'close']);
});

for (const provider of ['bigquery', 'storage']) {
  test(`${provider} probes finish or cancel without waiting for the cloud operation`, { timeout: 15_000 }, async (t) => {
    let entered, stalled = false;
    const operation = async () => {
      entered?.();
      if (stalled) return await new Promise(() => {});
      return [{}];
    };
    if (provider === 'bigquery') t.mock.method(BigQuery.prototype, 'createQueryJob', operation);
    else t.mock.method(Storage.prototype, 'bucket', () => ({ getMetadata: operation }));
    const probe = (options) => provider === 'bigquery'
      ? bigqueryConnectionTestProvider.testConnection(connection('gcpbigquery'), options)
      : gcsConnectionTestProvider.testConnection(connection('google_cloud_platform', { bucket_name: 'reports' }), options);
    assert.match(await probe(), /verified/);
    stalled = true;
    const started = new Promise((resolve) => { entered = resolve; });
    const controller = new AbortController();
    const pending = probe({ signal: controller.signal });
    await started;
    controller.abort();
    await assert.rejects(pending, /aborted/);
    await assert.rejects(probe({ signal: controller.signal }), /aborted/);
  });
}
