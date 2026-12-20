import assert from 'node:assert/strict';
import test from 'node:test';
import { AirflowApiServer, createSqliteMetadataStore } from '../dist/index.js';

test('resource writes preserve validation errors in single and bulk responses', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
  const create = store.createVariable;
  const request = async (method, payload, status) => {
    const response = await api.app.inject({ method, url: '/api/v2/variables',
      headers: { authorization: 'Bearer test' }, payload });
    assert.equal(response.statusCode, status, response.body);
    return response.json();
  };
  try {
    for (const error of [new TypeError('Invalid value'), new RangeError('Value out of range')]) {
      store.createVariable = async () => { throw error; };
      const value = { key: 'settings', value: 'value' };
      assert.equal((await request('POST', value, 400)).detail, error.message);
      const result = await request('PATCH', { actions: [{ action: 'create', entities: [value] }] }, 200);
      assert.deepEqual(result.create.success, []);
      assert.deepEqual(result.create.errors, [{ error: error.message, status_code: 400 }]);
    }
    store.createVariable = async () => { throw new Error('Storage unavailable'); };
    await request('POST', { key: 'settings', value: 'value' }, 500);
    await request('PATCH', { actions: [{ action: 'create', entities: [{ key: 'settings', value: 'value' }] }] }, 500);
  } finally { store.createVariable = create; await api.close(); await store.close(); }
});
