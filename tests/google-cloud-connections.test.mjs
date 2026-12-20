import assert from 'node:assert/strict';
import { BigQuery } from '@google-cloud/bigquery';
import { Storage } from '@google-cloud/storage';
import { GoogleAuth, OAuth2Client } from 'google-auth-library';
import test from 'node:test';
import { runWithTaskContext } from '../dist/context.js';
import { bigqueryConnectionTestProvider, BigQueryHook } from '../providers/bigquery/dist/index.js';
import { gcsConnectionTestProvider } from '../providers/gcs/dist/index.js';
import { createGoogleCloudAuthClient, readGoogleCloudAuthConfiguration, readGoogleCloudImpersonationChain } from '../providers/gcp/dist/index.js';

const connection = (type, extra = {}) => ({
  id: 'cloud', type, host: null, schema: null, login: null, password: null, port: null, extra,
});

test('Google Cloud connection checks use the configured project and bucket', async (t) => {
  const queries = [], buckets = [];
  t.mock.method(BigQuery.prototype, 'createQueryJob', async (options) => { queries.push(options); return [{}]; });
  t.mock.method(Storage.prototype, 'bucket', function (name) {
    buckets.push(name);
    return { async getMetadata() { return [{}]; } };
  });
  assert.match(await bigqueryConnectionTestProvider.testConnection(connection('gcpbigquery', {
    project_id: 'project', location: 'EU',
  })), /dry run/);
  assert.deepEqual(queries[0], { query: 'SELECT 1', useLegacySql: false, dryRun: true, location: 'EU' });
  assert.match(await gcsConnectionTestProvider.testConnection(connection('google_cloud_platform', {
    project_id: 'project', bucket_name: 'reports', retry_options: { autoRetry: false },
  })), /reports/);
  assert.deepEqual(buckets, ['reports']);
  const signal = AbortSignal.abort();
  await assert.rejects(bigqueryConnectionTestProvider.testConnection(connection('gcpbigquery'), { signal }), /aborted/);
  await assert.rejects(gcsConnectionTestProvider.testConnection(connection('google_cloud_platform'), { signal }), /aborted/);
  await assert.rejects(gcsConnectionTestProvider.testConnection(connection('google_cloud_platform', {
    api_key: 'example',
  })), /bucket_name/);
  await assert.rejects(gcsConnectionTestProvider.testConnection(connection('google_cloud_platform', {
    bucket_name: 'reports', retry_options: [],
  })), /retry_options/);
});

test('Google Cloud credential options resolve overrides and validate sources', async () => {
  const credentials = { type: 'service_account', project_id: 'from-key', client_email: 'example@example.test',
    private_key: 'example-key' };
  const config = readGoogleCloudAuthConfiguration(connection('google_cloud_platform', {
    keyfile_dict: JSON.stringify(credentials), scope: 'scope-a, scope-b', quota_project_id: 'quota',
    impersonation_chain: ['delegate@example.test', 'target@example.test'],
  }), { projectId: 'override' });
  assert.equal(config.projectId, 'override');
  assert.deepEqual(config.googleAuthOptions.credentials, credentials);
  assert.deepEqual(config.googleAuthOptions.scopes, ['scope-a', 'scope-b']);
  assert.deepEqual(config.impersonationChain, ['delegate@example.test', 'target@example.test']);
  assert.ok(await createGoogleCloudAuthClient(config));
  assert.equal(await createGoogleCloudAuthClient({ ...config, nativeAuthClientProvided: true }), undefined);
  assert.deepEqual(readGoogleCloudImpersonationChain('a, b'), ['a', 'b']);
  assert.throws(() => readGoogleCloudImpersonationChain(['a', '']), /impersonation/);
  assert.throws(() => readGoogleCloudAuthConfiguration(connection('google_cloud_platform', {
    key_path: '/example/key.json', keyfile_dict: credentials,
  })), /only one/);
  assert.throws(() => readGoogleCloudAuthConfiguration(connection('google_cloud_platform', {
    credential_config_file: '{invalid',
  })), /valid JSON/);
  assert.throws(() => readGoogleCloudAuthConfiguration(connection('google_cloud_platform', {
    keyfile_dict: 'invalid',
  })), /valid JSON/);
  assert.throws(() => readGoogleCloudAuthConfiguration(connection('google_cloud_platform', {
    scope: [1],
  })), /scope/);
  assert.equal(readGoogleCloudAuthConfiguration(connection('google_cloud_platform', {
    credential_config_file: '/example/config.json',
  })).googleAuthOptions.keyFilename, '/example/config.json');
});

test('Google Cloud impersonation uses default scopes and validates direct configuration', async (t) => {
  t.mock.method(GoogleAuth.prototype, 'getClient', async () => new OAuth2Client());
  t.mock.method(console, 'warn', () => {});
  const config = readGoogleCloudAuthConfiguration(connection('google_cloud_platform'), {
    impersonationChain: ['target@example.test'],
  });
  const client = await createGoogleCloudAuthClient(config);
  assert.deepEqual(client.targetScopes, ['https://www.googleapis.com/auth/cloud-platform']);
  await assert.rejects(createGoogleCloudAuthClient({ ...config, impersonationChain: [] }), /target service account/);
  await assert.rejects(createGoogleCloudAuthClient({ ...config, googleAuthOptions: { scopes: [] } }), /scope/);
  assert.throws(() => new BigQueryHook({ impersonationChain: [] }), /impersonation/);
});

test('BigQuery validates retry options as plain objects', async () => {
  const value = connection('gcpbigquery');
  await runWithTaskContext({ client: { async getConnection() { return value; } } }, async () => {
    const hook = new BigQueryHook({ gcpConnId: value.id });
    try {
      value.extra = { retry_options: new Date() };
      await assert.rejects(hook.getConnection(), /retry_options/);
      value.extra = { retry_options: Object.assign(Object.create(null), { autoRetry: false }) };
      assert.ok(await hook.getConnection());
    } finally { await hook.close(); }
  });
});
