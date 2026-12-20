import assert from 'node:assert/strict';
import test from 'node:test';
import { AirflowApiServer, createSqliteMetadataStore } from '../dist/index.js';

test('CLI login metadata advertises only configured provider methods', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const manager = {
    authenticate: () => null,
    authorizeRequest: () => false,
  };
  const empty = new AirflowApiServer({ metadataStore: store, authManager: manager, logger: false });
  const configured = new AirflowApiServer({ metadataStore: store, logger: false, authManager: {
    ...manager,
    getCliLoginMethods: async () => ({
      grantTypesSupported: ['authorization_code', 'urn:ietf:params:oauth:grant-type:device_code'],
      codeChallengeMethodsSupported: ['S256'], authorizationEndpoint: 'https://identity.example/authorize',
      deviceAuthorizationEndpoint: '/device', tokenEndpoint: '/auth/token', secret: 'private',
    }),
  } });
  const invalid = new AirflowApiServer({ metadataStore: store, logger: false, authManager: {
    ...manager, getCliLoginMethods: () => ({ grantTypesSupported: [], codeChallengeMethodsSupported: [],
      authorizationEndpoint: 'https://user:password@identity.example', deviceAuthorizationEndpoint: null, tokenEndpoint: null }),
  } });
  const get = (api, url = '/api/v2/auth/cli/metadata') => api.app.inject({ method: 'GET', url });
  try {
    const defaults = await get(empty);
    assert.equal(defaults.statusCode, 200);
    assert.deepEqual(defaults.json(), { grant_types_supported: [], code_challenge_methods_supported: [],
      authorization_endpoint: null, device_authorization_endpoint: null, token_endpoint: null });
    const response = await get(configured);
    assert.equal(response.statusCode, 200);
    assert.deepEqual(response.json(), {
      grant_types_supported: ['authorization_code', 'urn:ietf:params:oauth:grant-type:device_code'],
      code_challenge_methods_supported: ['S256'], authorization_endpoint: 'https://identity.example/authorize',
      device_authorization_endpoint: '/device', token_endpoint: '/auth/token',
    });
    assert.equal((await get(configured, '/api/v2/dags')).statusCode, 401);
    assert.equal((await get(invalid)).statusCode, 500);
  } finally {
    await empty.close(); await configured.close(); await invalid.close(); await store.close();
  }
});
