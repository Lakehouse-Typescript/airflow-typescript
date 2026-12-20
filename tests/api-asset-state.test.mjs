import assert from 'node:assert/strict';
import test from 'node:test';
import { AirflowApiServer, asset, createSqliteMetadataStore, DAG, LocalExecutor, task } from '../dist/index.js';

test('asset events, queues, materialization and state stores share metadata', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const output = asset('test://orders', { name: 'orders', extra: { owner: 'finance' } });
  const producer = new DAG({ dagId: 'producer', tasks: [task('publish', () => 1, { outlets: [output] })] });
  const consumer = new DAG({ dagId: 'consumer', isPausedUponCreation: false, schedule: output, tasks: [task('read', () => 1)] });
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
  const request = async (method, path, payload, expected = 200) => {
    const response = await api.app.inject({ method, url: '/api/v2/' + path,
      headers: { authorization: 'Bearer test' }, ...(payload === undefined ? {} : { payload }) });
    assert.equal(response.statusCode, expected, method + ' ' + path + ': ' + response.body);
    return response.body ? response.json() : null;
  };
  try {
    await new LocalExecutor({ metadataStore: store }).run(producer, { runId: 'run' });
    await store.saveDagDefinition(consumer.toDefinition(), undefined, undefined, undefined, consumer.timetable);
    const record = await store.getAssetRecordByUri(output.uri);
    const id = record.assetId;
    const assets = await request('GET', 'assets?name_prefix_pattern=orders');
    assert.equal(assets.total_entries, 1);
    assert.equal((await request('GET', 'assets/' + id)).uri, output.uri);
    await request('GET', 'assets/not-an-id', undefined, 400);
    await request('GET', 'assets/99999', undefined, 404);
    const aliasEvent = await store.createAssetEvent({ asset: output, aliases: ['daily_orders'], extra: { batch: 2 } });
    const aliases = await request('GET', 'assets/aliases');
    assert.equal(aliases.total_entries, 1);
    const aliasId = aliases.asset_aliases[0].id;
    assert.equal((await request('GET', 'assets/aliases/' + aliasId)).name, 'daily_orders');
    await request('GET', 'assets/aliases/invalid', undefined, 400);
    const event = await request('POST', 'assets/events', { asset_id: id, extra: { batch: '3' }, partition_key: 'today' });
    assert.ok(event.id);
    const events = await request('GET', 'assets/events?asset_id=' + id + '&extra=batch%3D3');
    assert.equal(events.total_entries, 1);
    assert.notEqual(event.id, aliasEvent.id);
    const queue = await request('GET', 'dags/consumer/assets/queuedEvents');
    assert.ok(queue.total_entries >= 1);
    assert.ok((await request('GET', 'assets/' + id + '/queuedEvents')).total_entries >= 1);
    await request('GET', 'dags/consumer/assets/' + id + '/queuedEvents');
    await request('DELETE', 'dags/consumer/assets/' + id + '/queuedEvents', undefined, 204);
    await request('DELETE', 'dags/consumer/assets/' + id + '/queuedEvents', undefined, 404);
    const materialized = await request('POST', 'assets/' + id + '/materialize', { dag_run_id: 'materialized', logical_date: null });
    assert.equal(materialized.dag_id, 'producer');
    assert.equal(materialized.dag_run_id, 'materialized');

    const state = 'assets/' + id + '/state-store';
    await request('PUT', state + '/checkpoint', { value: { offset: 3 } }, 204);
    assert.deepEqual((await request('GET', state + '/checkpoint')).value, { offset: 3 });
    assert.equal((await request('GET', state)).total_entries, 1);
    await request('DELETE', state + '/checkpoint', undefined, 204);
    await request('GET', state + '/checkpoint', undefined, 404);
    await request('PUT', state + '/other', { value: 1 }, 204);
    await request('DELETE', state, undefined, 204);
    assert.equal((await request('GET', state)).total_entries, 0);
  } finally { await api.close(); await store.close(); }
});

test('task state store API supports write, update, expiration and cleanup', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const dag = new DAG({ dagId: 'state', tasks: [task('work', () => 1)] });
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
  const request = async (method, path, payload, expected = 200) => {
    const response = await api.app.inject({ method, url: '/api/v2/' + path,
      headers: { authorization: 'Bearer test' }, ...(payload === undefined ? {} : { payload }) });
    assert.equal(response.statusCode, expected, method + ' ' + path + ': ' + response.body);
    return response.body ? response.json() : null;
  };
  const path = 'dags/state/dagRuns/run/taskInstances/work/state-store';
  try {
    await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    await request('PUT', path + '/checkpoint', { value: { offset: 1 }, expires_at: null }, 204);
    assert.deepEqual((await request('GET', path + '/checkpoint')).value, { offset: 1 });
    await request('PATCH', path + '/checkpoint', { value: { offset: 2 } });
    assert.equal((await request('GET', path)).total_entries, 1);
    await request('PATCH', path + '/missing', { value: 1 }, 404);
    await request('GET', path + '/missing', undefined, 404);
    await request('PUT', path + '/expired', { value: 1, expires_at: '2000-01-01T00:00:00Z' }, 204);
    assert.equal((await store.listExpiredTaskStateStoreEntries()).length, 1);
    assert.equal(await store.cleanupExpiredTaskStateStoreEntries(), 1);
    await request('DELETE', path + '/checkpoint', undefined, 204);
    await request('PUT', path + '/another', { value: false }, 204);
    await request('DELETE', path + '?all_map_indices=true', undefined, 204);
    assert.equal((await request('GET', path)).total_entries, 0);
  } finally { await api.close(); await store.close(); }
});
