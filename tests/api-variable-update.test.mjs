import assert from 'node:assert/strict';
import test from 'node:test';
import { AirflowApiServer, createSqliteMetadataStore } from '../dist/index.js';

test('variable updates preserve masked fields across single and bulk writes', async () => {
  const setting = 'AIRFLOW__CORE__HIDE_SENSITIVE_VAR_CONN_FIELDS';
  const previous = process.env[setting];
  process.env[setting] = 'true';
  const store = createSqliteMetadataStore(':memory:');
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
  const request = async (method, path, payload, status = 200) => {
    const response = await api.app.inject({
      method, url: '/api/v2/' + path, headers: { authorization: 'Bearer test' }, payload,
    });
    assert.equal(response.statusCode, status, response.body);
    return response.json();
  };
  const saved = async () => JSON.parse((await store.getVariable('settings')).value);
  try {
    const value = { region: 'east', password: 'example', nested: [{ token: 'sample', label: 'old' }] };
    const created = await request('POST', 'variables', { key: 'settings', value }, 201);
    const masked = JSON.parse(created.value);
    assert.deepEqual(masked, { region: 'east', password: '***', nested: [{ token: '***', label: 'old' }] });

    masked.region = 'west';
    await request('PATCH', 'variables/settings', { key: 'settings', value: masked });
    assert.deepEqual(await saved(), { ...value, region: 'west' });

    masked.nested[0].label = 'updated';
    const update = await request('PATCH', 'variables', { actions: [
      { action: 'update', entities: [{ key: 'settings', value: masked }] },
    ] });
    assert.deepEqual(update.update.success, ['settings']);
    assert.deepEqual(await saved(), { ...value, region: 'west', nested: [{ token: 'sample', label: 'updated' }] });

    masked.region = 'north';
    const overwrite = await request('PATCH', 'variables', { actions: [
      { action: 'create', action_on_existence: 'overwrite', entities: [{ key: 'settings', value: masked }] },
    ] });
    assert.deepEqual(overwrite.create.success, ['settings']);
    assert.equal((await saved()).password, 'example');
    assert.equal((await saved()).region, 'north');

    await request('PATCH', 'variables/missing', { key: 'missing', value: { password: '***' } }, 404);
  } finally {
    await api.close();
    await store.close();
    if (previous === undefined) delete process.env[setting]; else process.env[setting] = previous;
  }
});
