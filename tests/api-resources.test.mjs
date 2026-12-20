import assert from 'node:assert/strict';
import test from 'node:test';
import { AirflowApiServer, createSqliteMetadataStore } from '../dist/index.js';

async function fixture(action) {
  const store = createSqliteMetadataStore(':memory:');
  await store.initialize();
  const api = new AirflowApiServer({
    metadataStore: store, apiToken: 'test', logger: false,
    connectionTestProviders: [{
      connectionTypes: ['example'],
      async testConnection(connection) { return 'Connected to ' + connection.host; },
    }],
  });
  const request = async (method, path, payload, status = 200) => {
    const response = await api.app.inject({
      method, url: '/api/v2/' + path, headers: { authorization: 'Bearer test' },
      ...(payload === undefined ? {} : { payload }),
    });
    assert.equal(response.statusCode, status, method + ' ' + path + ': ' + response.body);
    return response.body ? response.json() : null;
  };
  const previous = process.env.AIRFLOW__CORE__TEST_CONNECTION;
  process.env.AIRFLOW__CORE__TEST_CONNECTION = 'enabled';
  try { await action(request, store); } finally {
    if (previous === undefined) delete process.env.AIRFLOW__CORE__TEST_CONNECTION;
    else process.env.AIRFLOW__CORE__TEST_CONNECTION = previous;
    await api.close(); await store.close();
  }
}

test('connection and variable endpoints create, filter, update and delete resources', async () => {
  await fixture(async (request, store) => {
    const connection = { connection_id: 'warehouse', conn_type: 'example', host: 'db.test', password: 'secret', extra: '{"region":"eu"}' };
    const created = await request('POST', 'connections', connection, 201);
    assert.equal(created.connection_id, 'warehouse');
    await request('POST', 'connections', connection, 409);
    await request('POST', 'connections', { ...connection, connection_id: 'bad', extra: '[1]' }, 422);
    const page = await request('GET', 'connections?connection_id_prefix_pattern=ware&order_by=-connection_id&limit=1');
    assert.equal(page.total_entries, 1);
    assert.equal((await request('GET', 'connections/warehouse')).host, 'db.test');
    await request('GET', 'connections/missing', undefined, 404);
    await request('PATCH', 'connections/warehouse', { ...connection, connection_id: 'other' }, 400);
    await request('PATCH', 'connections/warehouse?update_mask=unknown', connection, 400);
    const changed = await request('PATCH', 'connections/warehouse?update_mask=host', { ...connection, host: 'new.test' });
    assert.equal(changed.host, 'new.test');
    assert.equal((await request('POST', 'connections/test', { connection_id: 'warehouse' })).status, true);
    await request('POST', 'connections/test', { connection_id: 'missing' }, 404);
    await request('POST', 'connections/test', { connection_id: 'warehouse', conn_type: 'example' }, 422);
    const full = { ...connection, schema: null, login: null, port: null };
    assert.equal((await request('POST', 'connections/test', full)).status, true);
    await request('POST', 'connections/test', { ...full, password: '***' }, 422);
    await request('DELETE', 'connections/warehouse', undefined, 204);
    await request('DELETE', 'connections/warehouse', undefined, 404);

    const variable = { key: 'settings/app', value: { retries: 2 }, description: 'settings' };
    assert.equal((await request('POST', 'variables', variable, 201)).key, variable.key);
    await request('POST', 'variables', variable, 409);
    const variables = await request('GET', 'variables?variable_key_prefix_pattern=settings&order_by=-key');
    assert.equal(variables.total_entries, 1);
    assert.equal((await request('GET', 'variables/settings/app')).key, variable.key);
    await request('PATCH', 'variables/settings/app', { ...variable, key: 'other' }, 400);
    await request('PATCH', 'variables/settings/app?update_mask=bad', variable, 400);
    await request('PATCH', 'variables/settings/app?update_mask=value', { ...variable, value: 3 });
    assert.equal((await store.getVariable(variable.key)).value, '3');
    await request('DELETE', 'variables/settings/app', undefined, 204);
    await request('GET', 'variables/settings/app', undefined, 404);
    await request('DELETE', 'variables/settings/app', undefined, 404);
  });
});

test('pool endpoints preserve default pool rules and validate changes', async () => {
  await fixture(async (request) => {
    const pool = { name: 'batch', slots: 4, description: 'batch work', include_deferred: true };
    assert.equal((await request('POST', 'pools', pool, 201)).slots, 4);
    await request('POST', 'pools', pool, 409);
    assert.equal((await request('GET', 'pools?limit=2')).total_entries, 2);
    assert.equal((await request('GET', 'pools/batch')).include_deferred, true);
    await request('PATCH', 'pools/batch', { name: 'other', slots: 2 }, 400);
    await request('PATCH', 'pools/batch', { slots: -2 }, 400);
    assert.equal((await request('PATCH', 'pools/batch?update_mask=slots', { slots: 2, description: 'ignored' })).slots, 2);
    await request('PATCH', 'pools/default_pool', { description: 'changed' }, 400);
    assert.equal((await request('PATCH', 'pools/default_pool?update_mask=slots', { slots: 10 })).slots, 10);
    await request('DELETE', 'pools/default_pool', undefined, 400);
    await request('DELETE', 'pools/batch', undefined, 204);
    await request('GET', 'pools/batch', undefined, 404);
    await request('PATCH', 'pools/batch', { slots: 1 }, 404);
    await request('DELETE', 'pools/batch', undefined, 404);
  });
});

test('bulk resource operations honor conflict and missing-resource policies', async () => {
  await fixture(async (request) => {
    for (const [resource, key, make, deleteEntity] of [
      ['connections', 'connection_id', (id, n) => ({ connection_id: id, conn_type: 'example', host: 'host' + n }), (id) => id],
      ['variables', 'key', (id, n) => ({ key: id, value: n }), (id) => id],
      ['pools', 'name', (id, n) => ({ name: id, slots: n }), (id) => id],
    ]) {
      const bulk = async (action) => await request('PATCH', resource, { actions: [action] });
      const a = make('first', 1);
      assert.deepEqual((await bulk({ action: 'create', entities: [a] })).create.success, ['first']);
      assert.equal((await bulk({ action: 'create', entities: [a] })).create.errors[0].status_code, 409);
      assert.deepEqual((await bulk({ action: 'create', entities: [a], action_on_existence: 'skip' })).create.success, []);
      const overwritten = await bulk({ action: 'create', entities: [make('first', 2), make('second', 2)], action_on_existence: 'overwrite' });
      assert.deepEqual(overwritten.create.success, ['first', 'second'], resource + ': ' + JSON.stringify(overwritten));
      assert.equal((await bulk({ action: 'update', entities: [make('missing', 1)] })).update.errors[0].status_code, 404);
      assert.deepEqual((await bulk({ action: 'update', entities: [make('first', 3), make('missing', 3)],
        action_on_non_existence: 'skip' })).update.success, ['first']);
      assert.equal((await bulk({ action: 'delete', entities: [deleteEntity('missing')] })).delete.errors[0].status_code, 404);
      assert.deepEqual((await bulk({ action: 'delete', entities: [deleteEntity('first'), deleteEntity('missing')],
        action_on_non_existence: 'skip' })).delete.success, ['first']);
      assert.deepEqual((await bulk({ action: 'delete', entities: [deleteEntity('second')] })).delete.success, ['second']);
      assert.ok(key);
    }
    const restricted = await request('PATCH', 'pools', { actions: [
      { action: 'update', entities: [{ name: 'default_pool', slots: 2 }], update_mask: ['description'] },
      { action: 'delete', entities: ['default_pool'] },
    ] });
    assert.equal(restricted.update.errors[0].status_code, 400);
    assert.equal(restricted.delete.errors[0].status_code, 400);
    const immutable = await request('PATCH', 'variables', { actions: [
      { action: 'update', entities: [{ key: 'missing', value: 1 }], update_mask: ['key'], action_on_non_existence: 'skip' },
    ] });
    assert.equal(immutable.update.errors[0].status_code, 400);
    await request('PATCH', 'connections', { actions: [
      { action: 'update', entities: [{ connection_id: 'missing', conn_type: 'example' }], update_mask: ['unknown'] },
    ] }, 400);
  });
});
