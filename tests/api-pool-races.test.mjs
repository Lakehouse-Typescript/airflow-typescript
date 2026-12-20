import assert from 'node:assert/strict';
import test from 'node:test';
import { AirflowApiServer, createSqliteMetadataStore, DAG, LocalExecutor, task } from '../dist/index.js';

test('bulk pools honor conflict policies when creation races and work is active', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
  const create = store.tryCreatePool;
  const patch = async (action) => {
    const response = await api.app.inject({ method: 'PATCH', url: '/api/v2/pools',
      headers: { authorization: 'Bearer test' }, payload: { actions: [action] } });
    assert.equal(response.statusCode, 200, response.body);
    return response.json()[action.action];
  };
  try {
    store.tryCreatePool = async (pool) => {
      await create.call(store, { ...pool, slots: 1 });
      return false;
    };
    for (const policy of ['fail', 'skip', 'overwrite']) {
      const name = 'race_' + policy;
      const result = await patch({ action: 'create', entities: [{ name, slots: 4 }], action_on_existence: policy });
      if (policy === 'fail') assert.equal(result.errors[0].status_code, 409);
      else assert.deepEqual(result.success, policy === 'overwrite' ? [name] : []);
      assert.equal((await store.getPoolRecord(name)).slots, policy === 'overwrite' ? 4 : 1);
    }
    store.tryCreatePool = create;
    const dag = new DAG({ dagId: 'pool_work', tasks: [task('work', () => 1, { pool: 'race_skip' })] });
    await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    const instance = await store.getTaskInstance('pool_work', 'run', 'work', -1);
    await store.saveTaskInstance({ ...instance, state: 'scheduled', endDate: null });
    const single = await api.app.inject({ method: 'DELETE', url: '/api/v2/pools/race_skip',
      headers: { authorization: 'Bearer test' } });
    assert.equal(single.statusCode, 409, single.body);
    assert.match(single.json().detail, /active or scheduled tasks/);
    const deleted = await patch({ action: 'delete', entities: ['race_skip'] });
    assert.equal(deleted.errors[0].status_code, 409);
    assert.ok(await store.getPoolRecord('race_skip'));
  } finally {
    store.tryCreatePool = create;
    await api.close();
    await store.close();
  }
});

test('pool operations report changes between the initial read and mutation', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
  const get = store.getPoolRecord.bind(store);
  const create = store.tryCreatePool.bind(store);
  const remove = store.deletePool.bind(store);
  const request = async (method, url, payload, status) => {
    const response = await api.app.inject({ method, url, headers: { authorization: 'Bearer test' },
      ...(payload === undefined ? {} : { payload }) });
    assert.equal(response.statusCode, status, response.body);
    return response.json();
  };
  let raced = false;
  try {
    store.getPoolRecord = async (name) => {
      const record = await get(name);
      if (name === 'precheck' && !raced && record === null) {
        raced = true;
        await create({ poolName: name, slots: 1, description: null, includeDeferred: false, teamName: null });
      }
      return record;
    };
    const bulk = await request('PATCH', '/api/v2/pools', { actions: [{ action: 'create',
      entities: [{ name: 'precheck', slots: 4 }], action_on_existence: 'fail' }] }, 200);
    assert.equal(raced, true);
    assert.equal(bulk.create.errors[0].status_code, 409);
    assert.equal((await get('precheck')).slots, 1);
    store.getPoolRecord = get;

    store.tryCreatePool = async (pool) => {
      const created = await create(pool);
      if (created) await remove(pool.poolName);
      return created;
    };
    assert.match((await request('POST', '/api/v2/pools', { name: 'removed', slots: 1 }, 500)).detail, /could not be read/);
    store.tryCreatePool = create;

    store.deletePool = async () => false;
    assert.match((await request('DELETE', '/api/v2/pools/precheck', undefined, 409)).detail, /active or scheduled/);
    assert.ok(await get('precheck'));
  } finally {
    store.getPoolRecord = get;
    store.tryCreatePool = create;
    store.deletePool = remove;
    await api.close();
    await store.close();
  }
});
