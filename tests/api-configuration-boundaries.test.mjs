import assert from 'node:assert/strict';
import test from 'node:test';
import { AirflowApiServer, createSqliteMetadataStore } from '../dist/index.js';

test('API server validates its configuration before listening', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const token = process.env.AIRFLOW_TS_API_TOKEN;
  const executionToken = process.env.AIRFLOW_TS_EXECUTION_API_TOKEN;
  try {
    delete process.env.AIRFLOW_TS_API_TOKEN;
    delete process.env.AIRFLOW_TS_EXECUTION_API_TOKEN;
    for (const [options, message] of [
      [{ authRedirectProvider: {} }, /authRedirectProvider/], [{ authManager: {} }, /authManager/],
      [{ externalLogUrlProvider: 1 }, /externalLogUrlProvider/], [{ host: '' }, /host/],
      [{ port: 0 }, /port/], [{ apiToken: ' ' }, /API token/],
      [{ apiToken: 'test', executionApiToken: ' ' }, /Execution API token/],
      [{ executionApiSigningKey: 'short' }, /32 characters/], [{ taskWorkloadLeaseDurationMs: 2999 }, /lease duration/],
      [{ componentHealthThresholdMs: 0 }, /health threshold/], [{ regexpQueryTimeoutMs: -1 }, /Regexp query timeout/],
    ]) assert.throws(() => new AirflowApiServer({ metadataStore: store, ...options }), message);
    const unbound = new AirflowApiServer({ metadataStore: store, host: '0.0.0.0', logger: false });
    try { await assert.rejects(unbound.listen(), /Configure an API token or authManager/); }
    finally { await unbound.close(); }
  } finally {
    if (token === undefined) delete process.env.AIRFLOW_TS_API_TOKEN; else process.env.AIRFLOW_TS_API_TOKEN = token;
    if (executionToken === undefined) delete process.env.AIRFLOW_TS_EXECUTION_API_TOKEN;
    else process.env.AIRFLOW_TS_EXECUTION_API_TOKEN = executionToken;
    await store.close();
  }
});

test('configuration endpoints honor exposure and response formats', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
  const key = 'AIRFLOW__API__EXPOSE_CONFIG';
  const previous = process.env[key];
  const get = (path, accept) => api.app.inject({ method: 'GET', url: '/api/v2/' + path,
    headers: { authorization: 'Bearer test', accept } });
  try {
    const paths = ['config', 'config/section/core/option/executor'];
    process.env[key] = 'false';
    for (const path of paths) assert.equal((await get(path, 'application/json')).statusCode, 403, path);
    process.env[key] = 'true';
    for (const path of paths) {
      assert.equal((await get(path, 'application/xml')).statusCode, 406, path);
      const response = await get(path, 'text/plain');
      assert.equal(response.statusCode, 200, response.body);
      assert.match(response.headers['content-type'], /text\/plain/);
    }
  } finally {
    if (previous === undefined) delete process.env[key]; else process.env[key] = previous;
    await api.close(); await store.close();
  }
});

test('pool endpoints report invalid names and null settings', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
  const request = async (method, path, payload, status) => {
    const response = await api.app.inject({ method, url: '/api/v2/pools' + path,
      headers: { authorization: 'Bearer test' }, ...(payload === undefined ? {} : { payload }) });
    assert.equal(response.statusCode, status, method + ' ' + path + ': ' + response.body);
    return response.json();
  };
  try {
    assert.match((await request('POST', '', { name: '  ', slots: 1 }, 400)).message, /name/);
    const original = await store.getPoolRecord('default_pool');
    for (const field of ['slots', 'include_deferred']) {
      assert.match((await request('PATCH', '/default_pool?update_mask=' + field, { [field]: null }, 422)).detail,
        /cannot be null/);
    }
    assert.deepEqual(await store.getPoolRecord('default_pool'), original);
    await request('POST', '', { name: 'reports', slots: 2, description: 'Reports' }, 201);
    const updated = await request('PATCH', '/reports', { name: null, description: null, team_name: null }, 200);
    assert.equal(updated.description, null);
    assert.match((await request('DELETE', '/default_pool', undefined, 400)).detail, /cannot be deleted/);
  } finally { await api.close(); await store.close(); }
});
