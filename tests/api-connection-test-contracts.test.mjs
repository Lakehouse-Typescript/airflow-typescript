import assert from 'node:assert/strict';
import test from 'node:test';
import { AirflowApiServer, createSqliteMetadataStore } from '../dist/index.js';

test('connection testing validates configuration and preserves masked nested updates', async () => {
  const original = process.env.AIRFLOW__CORE__TEST_CONNECTION;
  const store = createSqliteMetadataStore(':memory:');
  let testedConnection;
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false,
    connectionTestProviders: [{ connectionTypes: ['example'], async testConnection(connection) { testedConnection = connection; return 'Connected'; } }] });
  const request = async (method, path, payload, status) => {
    const response = await api.app.inject({ method, url: '/api/v2/' + path,
      headers: { authorization: 'Bearer test' }, payload });
    assert.equal(response.statusCode, status, path + ': ' + response.body);
    return response.json();
  };
  try {
    process.env.AIRFLOW__CORE__TEST_CONNECTION = 'disabled';
    assert.match((await request('POST', 'connections/test', { connection_id: 'sample' }, 400)).detail, /disabled/);
    process.env.AIRFLOW__CORE__TEST_CONNECTION = 'enabled';
    const full = { connection_id: 'sample', conn_type: 'example', host: null, login: null,
      schema: null, port: null, password: null, extra: null };
    assert.match((await request('POST', 'connections/test', { ...full, conn_type: null }, 422)).detail, /conn_type/);
    assert.match((await request('POST', 'connections/test', { ...full, extra: '[' }, 422)).detail, /JSON object/);
    assert.match((await request('POST', 'connections/test', { ...full, extra: '{"nested":[{"token":"***"}]}' }, 422)).detail, /masked/);
    assert.equal((await request('POST', 'connections/test', full, 200)).status, true);
    for (const field of ['host', 'login', 'schema', 'port', 'password', 'extra']) {
      assert.equal(testedConnection[field], null, field);
    }

    const extra = { region: 'east', nested: { token: 'stored-value', label: 'old' },
      endpoints: [{ password: 'stored-password', host: 'old' }] };
    const connection = { connection_id: 'sample', conn_type: 'example', password: 'stored-password', extra: JSON.stringify(extra) };
    const created = await request('POST', 'connections', connection, 201);
    assert.match((await request('PATCH', 'connections/missing', { ...connection, connection_id: 'missing' }, 404)).detail, /not found/);
    assert.match((await request('PATCH', 'connections/sample', { ...connection, extra: '[' }, 422)).detail, /JSON object/);
    assert.deepEqual((await store.getConnection('sample')).extra, extra);
    const masked = JSON.parse(created.extra);
    assert.equal(masked.nested.token, '***');
    assert.equal(masked.endpoints[0].password, '***');
    masked.nested.label = 'new';
    masked.endpoints[0].host = 'new';
    await request('PATCH', 'connections/sample', { ...connection, extra: JSON.stringify(masked) }, 200);
    const saved = await store.getConnection('sample');
    assert.deepEqual(saved.extra, { ...extra, nested: { ...extra.nested, label: 'new' },
      endpoints: [{ ...extra.endpoints[0], host: 'new' }] });
    await request('PATCH', 'connections/sample?update_mask=password&update_mask=extra',
      { connection_id: 'sample', conn_type: 'example' }, 200);
    const cleared = await store.getConnection('sample');
    assert.equal(cleared.password, null);
    assert.equal(cleared.extra, null);
  } finally {
    if (original === undefined) delete process.env.AIRFLOW__CORE__TEST_CONNECTION;
    else process.env.AIRFLOW__CORE__TEST_CONNECTION = original;
    await api.close(); await store.close();
  }
});
