import assert from 'node:assert/strict';
import test from 'node:test';
import { AirflowApiServer, asset, createSqliteMetadataStore, DAG, task } from '../dist/index.js';

test('asset queue deletion respects asset, DAG and cutoff filters', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
  const first = asset('test://first');
  const second = asset('test://second');
  const request = async (method, path, status = 200) => {
    const response = await api.app.inject({ method, url: '/api/v2/' + path,
      headers: { authorization: 'Bearer test' } });
    assert.equal(response.statusCode, status, path + ': ' + response.body);
    return response.body ? response.json() : null;
  };
  try {
    for (const [dagId, schedule] of [['one', first], ['two', first], ['three', second]]) {
      const dag = new DAG({ dagId, schedule, isPausedUponCreation: false, tasks: [task('work', () => 1)] });
      await store.saveDagDefinition(dag.toDefinition(), undefined, undefined, undefined, dag.timetable);
    }
    await store.createAssetEvent({ asset: first });
    await store.createAssetEvent({ asset: second });
    const firstId = (await store.getAssetRecordByUri(first.uri)).assetId;
    const secondId = (await store.getAssetRecordByUri(second.uri)).assetId;
    assert.equal((await request('GET', `assets/${firstId}/queuedEvents`)).total_entries, 2);
    assert.equal((await request('GET', `dags/one/assets/${firstId}/queuedEvents`)).dag_id, 'one');
    await request('DELETE', `assets/${firstId}/queuedEvents?before=2000-01-01T00:00:00Z`, 404);
    await request('DELETE', `assets/${firstId}/queuedEvents?before=2100-01-01T00:00:00Z`, 204);
    assert.equal((await request('GET', 'dags/one/assets/queuedEvents')).total_entries, 0);
    assert.equal((await request('GET', `assets/${secondId}/queuedEvents`)).total_entries, 1);
    await request('GET', `dags/one/assets/${firstId}/queuedEvents`, 404);
    await request('DELETE', 'dags/three/assets/queuedEvents', 204);
    await request('DELETE', 'dags/three/assets/queuedEvents', 404);
    await request('DELETE', 'assets/invalid/queuedEvents', 400);
    await request('DELETE', 'dags/one/assets/invalid/queuedEvents', 400);
    await request('GET', 'dags/one/assets/invalid/queuedEvents', 400);
    assert.equal((await request('GET', 'assets/events')).total_entries, 2);
  } finally { await api.close(); await store.close(); }
});

test('asset queue routes reject date-time values that cannot be represented as dates', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
  try {
    for (const method of ['GET', 'DELETE']) {
      for (const path of ['assets/1/queuedEvents', 'dags/one/assets/queuedEvents', 'dags/one/assets/1/queuedEvents']) {
        const response = await api.app.inject({ method,
          url: `/api/v2/${path}?before=2026-01-01T23:59:60Z`, headers: { authorization: 'Bearer test' } });
        assert.equal(response.statusCode, 400, `${method} ${path}: ${response.body}`);
        assert.match(response.json().detail, /before must be a valid date-time/);
      }
    }
  } finally { await api.close(); await store.close(); }
});
