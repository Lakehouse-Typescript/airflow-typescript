import assert from 'node:assert/strict';
import test from 'node:test';
import { createSqliteMetadataStore } from '../dist/index.js';

test('resource writes report records removed before the readback', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const getConnection = store.getConnection.bind(store);
  const getVariable = store.getVariable.bind(store);
  try {
    assert.equal(await store.updateConnection('missing', { connType: 'example' }), null);
    assert.equal(await store.updateVariable('missing', 'value', undefined), null);

    store.getConnection = async (id) => {
      await store.deleteConnection(id);
      return await getConnection(id);
    };
    await assert.rejects(store.createConnection({ connectionId: 'removed', connType: 'example' }),
      /created Airflow connection could not be read/);
    assert.equal(await getConnection('removed'), null);

    store.getVariable = async (key) => {
      await store.deleteVariable(key);
      return await getVariable(key);
    };
    await assert.rejects(store.createVariable('removed', 'value'), /created Airflow variable could not be read/);
    await assert.rejects(store.setVariable('removed', 'value'), /was not stored/);
    assert.equal(await getVariable('removed'), null);
  } finally {
    store.getConnection = getConnection;
    store.getVariable = getVariable;
    await store.close();
  }
});
