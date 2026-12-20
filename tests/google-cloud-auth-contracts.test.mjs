import assert from 'node:assert/strict';
import test from 'node:test';
import { GoogleAuth } from 'google-auth-library';
import { createGoogleCloudAuthClient, readGoogleCloudAuthConfiguration } from '../providers/gcp/dist/index.js';

const connection = (extra = {}, type = 'google_cloud_platform') => ({
  id: 'cloud', type, host: null, port: null, login: null, password: null, schema: null, extra,
});

test('Google Cloud validates credential sources, scopes and authentication options', () => {
  assert.throws(() => readGoogleCloudAuthConfiguration(connection({}, 'mysql')), /Google Cloud connection/);
  for (const [extra, pattern] of [
    [{ credential_config_file: '{}' }, /supported credential/],
    [{ credential_config_file: '{"type":"unknown"}' }, /supported credential/],
    [{ keyfile_dict: { type: 'service_account', client_email: 'example' } }, /service account/],
    [{ scope: ' , ' }, /at least one scope/],
    [{ project: 123 }, /project/],
    [{ api_key: 'example', impersonation_chain: 'target@example.test' }, /cannot be combined/],
  ]) assert.throws(() => readGoogleCloudAuthConfiguration(connection(extra)), pattern);
  const credentials = { type: 'authorized_user', client_id: 'example',
    client_secret: 'example', refresh_token: 'example' };
  const config = readGoogleCloudAuthConfiguration(connection({
    credential_config_file: JSON.stringify(credentials), scope: [' scope-a ', ' scope-b '],
  }));
  assert.deepEqual(config.googleAuthOptions.credentials, credentials);
  assert.deepEqual(config.googleAuthOptions.scopes, ['scope-a', 'scope-b']);
});

test('Google Cloud resolves quota clients and validates impersonation scopes', async (t) => {
  const client = {};
  t.mock.method(GoogleAuth.prototype, 'getClient', async () => client);
  const quota = readGoogleCloudAuthConfiguration(connection({ quota_project_id: 'quota' }));
  assert.equal(await createGoogleCloudAuthClient(quota), client);
  const impersonated = readGoogleCloudAuthConfiguration(connection({
    impersonation_chain: 'target@example.test',
  }), {}, { scopes: [] });
  await assert.rejects(createGoogleCloudAuthClient(impersonated), /non-empty scope/);
});
