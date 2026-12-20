import assert from 'node:assert/strict';
import test from 'node:test';
import { runWithTaskContext } from '../dist/context.js';
import { BigQueryHook } from '../providers/bigquery/dist/index.js';
import { GCSHook } from '../providers/gcs/dist/index.js';
import { HttpHook, HttpResponseError } from '../providers/http/dist/index.js';
import { MongoHook } from '../providers/mongo/dist/index.js';
import { S3Hook } from '../providers/s3/dist/index.js';

function connection(type, overrides = {}) {
  return { id: 'cloud', type, host: null, schema: null, login: null, password: null, port: null,
    extra: null, ...overrides };
}

function withConnection(value, action) {
  return runWithTaskContext({ client: {
    async getConnection() { return value; },
    async getConnectionOrThrow() { return value; },
  } }, action);
}

test('cloud hook options validate before creating clients', () => {
  for (const [Hook, options] of [
    [S3Hook, { awsConnId: '' }], [S3Hook, { regionName: '' }], [S3Hook, { bucketName: '' }],
    [GCSHook, { gcpConnId: '' }], [GCSHook, { projectId: '' }], [GCSHook, { quotaProjectId: '' }],
    [GCSHook, { bucketName: '' }], [GCSHook, { clientOptions: [] }], [GCSHook, { requestTimeoutMs: 0 }],
    [BigQueryHook, { gcpConnId: '' }], [BigQueryHook, { projectId: '' }], [BigQueryHook, { quotaProjectId: '' }],
    [BigQueryHook, { location: '' }], [BigQueryHook, { useLegacySql: 1 }], [BigQueryHook, { clientOptions: [] }],
    [MongoHook, { mongoConnId: '' }], [MongoHook, { databaseName: '' }], [MongoHook, { clientOptions: [] }],
    [MongoHook, { connectionTimeoutMs: -1 }],
  ]) assert.throws(() => new Hook(options), undefined, JSON.stringify(options));
  assert.throws(() => new HttpHook({ httpConnId: '' }), /connection ID/);
  assert.throws(() => new HttpHook({ fetch: 3 }), /Fetch/);
});

test('S3 configuration failures can be corrected before retrying the hook', async () => {
  const value = connection('aws');
  await withConnection(value, async () => {
    const hook = new S3Hook({ awsConnId: 'cloud' });
    try {
      for (const [extra, message] of [
        [{ force_path_style: 'yes' }, /force_path_style/], [{ config_kwargs: [] }, /config_kwargs/],
        [{ config_kwargs: { s3: [] } }, /config_kwargs.s3/],
        [{ config_kwargs: { s3: { addressing_style: 'bad' } } }, /addressing_style/],
        [{ service_config: [] }, /service_config/], [{ service_config: { s3: [] } }, /service_config.s3/],
        [{ bucket_name: 1 }, /bucket_name/],
      ]) {
        value.extra = extra;
        await assert.rejects(hook.getConnection(), message);
      }
      value.extra = { service_config: { s3: { bucket_name: 'reports' } }, force_path_style: true };
      const client = await hook.getConnection();
      client.send = async (command) => {
        if (command.input.Key === 'missing') throw { $metadata: { httpStatusCode: 404 } };
        if (command.input.Key === 'denied') throw new Error('denied');
        return {};
      };
      assert.equal(await hook.checkForKey('missing'), false);
      await assert.rejects(hook.checkForKey('denied'), /denied/);
      await assert.rejects(hook.readKey('empty'), /body/);
      await assert.rejects(hook.listKeys(undefined, { prefix: 1 }), /prefix/);
    } finally { await hook.close(); await hook.close(); }
  });
});

test('Google Cloud hooks validate connection extras and query responses', async () => {
  for (const Hook of [GCSHook, BigQueryHook]) {
    const value = connection('google_cloud_platform');
    await withConnection(value, async () => {
      const hook = new Hook({ gcpConnId: 'cloud', clientOptions: { authClient: {} } });
      try {
        for (const [extra, message] of [
          [{ num_retries: -1 }, /num_retries/], [{ num_retries: 'bad' }, /num_retries/],
          [{ api_endpoint: 1 }, /api_endpoint/], [{ retry_options: [] }, /retry_options/],
        ]) {
          value.extra = extra;
          await assert.rejects(hook.getConnection(), message);
        }
        value.extra = { num_retries: '2', bucket_name: 'reports', location: 'EU' };
        const client = await hook.getConnection();
        assert.ok(client);
        if (Hook === BigQueryHook) {
          await assert.rejects(hook.query('select 1', null), /options/);
          for (const [reply, message] of [[[], /job status/], [[[], null, { jobComplete: false }], /continuation/]]) {
            client.createQueryJob = async () => [{ async getQueryResults() { return reply; } }];
            await assert.rejects(hook.run('select 1'), message);
          }
        }
      } finally { await hook.close(); }
    });
  }
});

test('HTTP hooks validate connection URLs and request options', async () => {
  for (const [overrides, message] of [
    [{ type: 'other' }, /type/], [{ host: '' }, /host/], [{ host: 'example.test', schema: 'ftp' }, /schema/],
    [{ host: 'http://[' }, /invalid host/], [{ host: 'ftp://example.test' }, /HTTP or HTTPS/],
    [{ host: 'http://user:pass@example.test' }, /credentials/], [{ host: 'example.test', port: 0 }, /port/],
    [{ host: 'example.test', extra: { headers: [] } }, /headers/],
    [{ host: 'example.test', extra: { headers: { x: 1 } } }, /header/],
  ]) {
    const value = connection('http', overrides);
    const hook = new HttpHook({ httpConnId: 'cloud', connection: value, fetch: async () => new Response('ok') });
    await assert.rejects(hook.run(), message);
  }
  let url;
  const hook = new HttpHook({ httpConnId: 'cloud', connection: connection('http', { host: '::1', port: 8080 }),
    fetch: async (input) => { url = input; return new Response('missing', { status: 404 }); } });
  await assert.rejects(hook.run(1), /endpoint/);
  await assert.rejects(hook.run('', null), /options/);
  await assert.rejects(hook.run('', { checkResponse: 1 }), /checkResponse/);
  await assert.rejects(hook.run('items'), HttpResponseError);
  assert.equal(url, 'http://[::1]:8080/items');
  assert.equal((await hook.run('items', { checkResponse: false })).status, 404);
});
