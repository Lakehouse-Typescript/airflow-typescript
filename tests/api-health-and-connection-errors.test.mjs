import assert from 'node:assert/strict';
import test from 'node:test';
import { AirflowApiServer, createSqliteMetadataStore } from '../dist/index.js';

test('health and connection endpoints report unavailable dependencies and ownership conflicts', async () => {
  const keys = ['AIRFLOW__CORE__TEST_CONNECTION', 'AIRFLOW__CORE__MULTI_TEAM', 'AIRFLOW_CONN_BROKEN',
    'AIRFLOW_TS_API_TOKEN', 'AIRFLOW_TS_EXECUTION_API_TOKEN', 'AIRFLOW_TS_EXECUTION_API_SIGNING_KEY'];
  const previous = keys.map((key) => process.env[key]);
  for (const key of keys) delete process.env[key];
  process.env[keys[1]] = 'true';
  process.env[keys[2]] = 'invalid connection';
  const store = createSqliteMetadataStore(':memory:');
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
  const unconfigured = new AirflowApiServer({ metadataStore: store, logger: false });
  const request = async (server, method, path, payload, status) => {
    const response = await server.app.inject({ method, url: '/api/v2/' + path,
      headers: { authorization: 'Bearer test' }, ...(payload === undefined ? {} : { payload }) });
    assert.equal(response.statusCode, status, path + ': ' + response.body);
    return response.json();
  };
  const checkHealth = store.checkHealth;
  const listHeartbeats = store.listComponentHeartbeats;
  try {
    store.checkHealth = async () => { throw new Error('Database unavailable'); };
    assert.equal((await request(api, 'GET', 'monitor/health', undefined, 200)).metadatabase.status, 'unhealthy');
    store.checkHealth = checkHealth;
    store.listComponentHeartbeats = async () => { throw new Error('Heartbeat unavailable'); };
    assert.equal((await request(api, 'GET', 'monitor/health', undefined, 200)).metadatabase.status, 'unhealthy');
    store.listComponentHeartbeats = listHeartbeats;

    const connection = { connection_id: 'owned', conn_type: 'example' };
    process.env[keys[0]] = 'disabled';
    assert.match((await request(api, 'POST', 'connections/enqueue-test', connection, 400)).detail, /disabled/);
    process.env[keys[0]] = 'enabled';
    assert.match((await request(unconfigured, 'POST', 'connections/enqueue-test', connection, 503)).detail, /credentials/);
    assert.match((await request(api, 'POST', 'connections/enqueue-test', { ...connection, extra: '[' }, 422)).detail, /JSON/);
    assert.match((await request(api, 'POST', 'connections/test', { connection_id: 'broken' }, 422)).detail, /environment/);
    await store.syncTeams(['data', 'other']);
    await store.createConnection({ connectionId: 'owned', connType: 'example', teamName: 'data' });
    assert.match((await request(api, 'POST', 'connections/enqueue-test',
      { ...connection, team_name: 'other', commit_on_success: true }, 409)).detail, /ownership/);
  } finally {
    store.checkHealth = checkHealth;
    store.listComponentHeartbeats = listHeartbeats;
    await api.close(); await unconfigured.close(); await store.close();
    keys.forEach((key, index) => {
      if (previous[index] === undefined) delete process.env[key];
      else process.env[key] = previous[index];
    });
  }
});
