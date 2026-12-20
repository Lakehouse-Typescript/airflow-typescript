import assert from 'node:assert/strict';
import { setTimeout as delay } from 'node:timers/promises';
import test from 'node:test';
import {
  AirflowApiServer, createSqliteMetadataStore, DAG, TaskWorkerService, task,
} from '../dist/index.js';

test('queued connection tests complete and commit only successful connections', { timeout: 30_000 }, async () => {
  const key = 'AIRFLOW__CORE__TEST_CONNECTION';
  const previous = process.env[key];
  process.env[key] = 'enabled';
  const store = createSqliteMetadataStore(':memory:');
  const provider = { connectionTypes: ['example'], async testConnection(connection) {
    if (connection.host === 'bad') throw new Error('Connection failed.');
    return 'Connected to ' + connection.host;
  } };
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'token', executionApiToken: 'token',
    connectionTestProviders: [provider], logger: false });
  let worker;
  const request = async (method, path, payload, expected = 200, headers = {}) => {
    const response = await api.app.inject({ method, url: '/api/v2/' + path,
      headers: { authorization: 'Bearer token', ...headers }, ...(payload === undefined ? {} : { payload }) });
    assert.equal(response.statusCode, expected, method + ' ' + path + ': ' + response.body);
    return response.body ? response.json() : null;
  };
  try {
    const apiUrl = await api.app.listen({ host: '127.0.0.1', port: 0 });
    worker = new TaskWorkerService({ apiUrl, executionApiToken: 'token', workerId: 'connection-worker',
      pollIntervalMs: 25, connectionTestProviders: [provider] });
    worker.start();
    for (const [id, host, state] of [['good', 'warehouse', 'success'], ['bad', 'bad', 'failed']]) {
      const queued = await request('POST', 'connections/enqueue-test', {
        connection_id: id, conn_type: 'example', host, password: 'private', commit_on_success: true,
      }, 202);
      assert.equal(queued.state, 'queued');
      let result;
      for (let attempt = 0; attempt < 200; attempt++) {
        result = await request('GET', 'connections/enqueue-test', undefined, 200,
          { 'airflow-connection-test-token': queued.token });
        if (result.state === 'success' || result.state === 'failed') break;
        await delay(20);
      }
      assert.equal(result.state, state);
      assert.equal((await store.getConnection(id)) !== null, state === 'success');
      assert.ok(result.result_message);
    }
    await request('GET', 'connections/enqueue-test', undefined, 404, { 'airflow-connection-test-token': 'missing' });
  } finally {
    await worker?.stop(); await api.close(); await store.close();
    if (previous === undefined) delete process.env[key]; else process.env[key] = previous;
  }
});

test('backfill API previews, pauses, resumes and cancels queued runs', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'token', logger: false });
  const request = async (method, path, payload, expected = 200) => {
    const response = await api.app.inject({ method, url: '/api/v2/' + path, headers: { authorization: 'Bearer token' },
      ...(payload === undefined ? {} : { payload }) });
    assert.equal(response.statusCode, expected, method + ' ' + path + ': ' + response.body);
    return response.body ? response.json() : null;
  };
  try {
    const dag = new DAG({ dagId: 'backfill_api', startDate: new Date('2026-01-01T00:00:00Z'),
      schedule: '@daily', isPausedUponCreation: false, tasks: [task('work', () => 1)] });
    await store.saveDagDefinition(dag.toDefinition());
    const body = { dag_id: 'backfill_api', from_date: '2026-01-02T00:00:00Z', to_date: '2026-01-04T00:00:00Z' };
    const preview = await request('POST', 'backfills/dry_run', body);
    assert.equal(preview.total_entries, 3);
    const created = await request('POST', 'backfills', body);
    const id = created.id;
    assert.ok(id > 0);
    assert.equal((await request('GET', 'backfills?dag_id=backfill_api')).total_entries, 1);
    assert.equal((await request('GET', 'backfills/' + id)).dag_id, 'backfill_api');
    assert.equal((await request('GET', 'backfills/' + id + '/dag_runs')).total_entries, 3);
    await request('PUT', 'backfills/' + id + '/pause');
    assert.equal((await store.getBackfillRecord(id)).isPaused, true);
    await request('PUT', 'backfills/' + id + '/unpause');
    assert.equal((await store.getBackfillRecord(id)).isPaused, false);
    const cancelled = await request('PUT', 'backfills/' + id + '/cancel');
    assert.ok(cancelled.completed_at);
    assert.equal((await store.getBackfillRecord(id)).state, 'cancelled');
    assert.ok((await store.listBackfillDagRunRecords(id)).items.every((run) => run.dagRunState === 'failed'));
    await request('PUT', 'backfills/' + id + '/cancel', undefined, 409);
    await request('GET', 'backfills/invalid', undefined, 400);
    await request('GET', 'backfills/99999', undefined, 404);
  } finally { await api.close(); await store.close(); }
});
