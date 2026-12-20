import assert from 'node:assert/strict';
import test from 'node:test';
import { AirflowApiServer, createSqliteMetadataStore } from '../dist/index.js';

test('bulk connection and variable creation reports concurrent inserts', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
  const createConnection = store.createConnection.bind(store);
  const createVariable = store.createVariable.bind(store);
  const request = async (path, action, status = 200) => {
    const response = await api.app.inject({ method: 'PATCH', url: '/api/v2/' + path,
      headers: { authorization: 'Bearer test' }, payload: { actions: [action] } });
    assert.equal(response.statusCode, status, response.body);
    return response.json();
  };
  try {
    // Another writer inserts after the initial existence check.
    store.createConnection = async (...args) => { await createConnection(...args); return createConnection(...args); };
    store.createVariable = async (...args) => { await createVariable(...args); return createVariable(...args); };
    const connection = { connection_id: 'racing_connection', conn_type: 'postgres' };
    let result = await request('connections', { action: 'create', entities: [connection] });
    assert.equal(result.create.errors[0].status_code, 409);
    assert.ok(await store.getConnection(connection.connection_id));
    result = await request('variables', { action: 'create', entities: [{ key: 'racing_variable', value: 'value' }] });
    assert.equal(result.create.errors[0].status_code, 409);
    assert.equal((await store.getVariable('racing_variable')).value, 'value');
    result = await request('connections', { action: 'create', entities: [{ ...connection, extra: 'invalid JSON' }] }, 422);
    assert.match(result.detail, /JSON object/);
  } finally {
    store.createConnection = createConnection;
    store.createVariable = createVariable;
    await api.close();
    await store.close();
  }
});
