import assert from 'node:assert/strict';
import test from 'node:test';
import { AirflowApiServer, createSqliteMetadataStore, DAG, LocalExecutor, task } from '../dist/index.js';

test('resource routes reject malformed identifiers and report missing records', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
  const request = async (method, path, status, payload, headers = {}) => {
    const response = await api.app.inject({ method, url: '/api/v2/' + path,
      headers: { authorization: 'Bearer test', ...headers }, ...(payload === undefined ? {} : { payload }) });
    assert.equal(response.statusCode, status, method + ' ' + path + ' ' + response.body);
  };
  try {
    for (const method of ['GET', 'DELETE']) {
      for (const suffix of ['state-store', 'state-store/key', 'queuedEvents']) {
        await request(method, 'assets/invalid/' + suffix, 400);
      }
    }
    for (const method of ['GET', 'PUT', 'DELETE']) {
      await request(method, 'assets/invalid/state-store/key', 400, method === 'PUT' ? { value: 1 } : undefined);
      await request(method, 'assets/999999/state-store/key', 404, method === 'PUT' ? { value: 1 } : undefined);
    }
    await request('GET', 'assets/999999/state-store', 404);
    await request('DELETE', 'assets/999999/state-store', 404);
    for (const method of ['GET', 'DELETE']) {
      await request(method, 'dags/absent/assets/invalid/queuedEvents', 400);
      await request(method, 'dags/absent/assets/999999/queuedEvents', 404);
    }
    for (const suffix of ['', '/dag_runs', '/pause', '/unpause', '/cancel']) {
      const method = suffix === '' || suffix === '/dag_runs' ? 'GET' : 'PUT';
      await request(method, 'backfills/invalid' + suffix, 400);
      await request(method, 'backfills/999999' + suffix, 404);
    }
    await request('GET', 'backfills?dag_id=absent', 404);
    for (const path of ['backfills', 'backfills/dry_run']) {
      await request('POST', path, 404, { dag_id: 'absent', from_date: '2026-01-01T00:00:00Z',
        to_date: '2026-01-02T00:00:00Z' });
    }
    await request('GET', 'importErrors/invalid', 422);
    await request('GET', 'importErrors/999999', 404);
    await request('PUT', 'parseDagFile/invalid', 404);
    await request('GET', 'dags/absent/details', 404);
    await request('POST', 'dags/absent/favorite', 404);
    await request('POST', 'dags/absent/unfavorite', 404);
    await request('DELETE', 'dags/absent', 404);
    await request('GET', 'dags/absent/dagVersions/diff?base_version_number=1&target_version_number=2', 404);
    await request('GET', 'dags/absent/dagVersions/invalid', 422);
    await request('GET', 'dags/absent/dagVersions/999999', 404);
    await request('GET', 'dagSources/absent', 406, undefined, { accept: 'application/xml' });
    await request('GET', 'dagSources/absent', 404);
    await request('GET', 'dagSources/absent?version_number=1', 404);
    await request('GET', 'dags/absent/tasks/work', 404);
    await request('GET', 'dags/absent/dagRuns/run/wait?interval=0', 422);
    await request('PATCH', 'pools/default_pool', 400, { slots: 2 });
    await request('DELETE', 'pools/default_pool', 400);

    const base = 'dags/absent/dagRuns/run';
    const instance = base + '/taskInstances/work';
    await request('GET', base + '/hitlDetails?region_index=1', 400);
    await request('GET', instance + '/invalid/hitlDetails', 400);
    await request('PATCH', instance + '/invalid/hitlDetails', 400, { chosen_options: ['yes'] });
    await request('GET', instance + '/-1/hitlDetails', 404);
    await request('PATCH', instance + '/-1/hitlDetails', 404, { chosen_options: ['yes'] });
    await request('GET', instance + '/-1/hitlDetails/tries/invalid', 400);
    await request('GET', instance + '/-1/hitlDetails/tries/1', 404);
    await request('GET', instance + '/invalid/dependencies', 400);
    await request('GET', instance + '/invalid/tries', 400);
    await request('GET', instance + '/tries/invalid', 400);
    await request('GET', instance + '/invalid/tries/1', 400);
    await request('GET', instance + '/-1/tries/invalid', 400);
    await request('GET', instance + '/logs/invalid', 400);
    await request('GET', instance + '/logs/1', 404);
    await request('GET', instance + '/externalLogUrl/0', 400);
    await request('GET', instance + '/externalLogUrl/1', 400);
    await request('GET', instance + '/state-store', 404);
    await request('GET', instance + '/state-store/key', 404);
    await request('PUT', instance + '/state-store/key', 404, { value: 1 });
    await request('PATCH', instance + '/state-store/key', 404, { value: 1 });
  } finally { await api.close(); await store.close(); }
});

test('task log cursors and missing task history are validated for existing runs', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
  const request = async (path, status) => {
    const response = await api.app.inject({ method: 'GET', url: '/api/v2/dags/valid/dagRuns/run/taskInstances/work/' + path,
      headers: { authorization: 'Bearer test' } });
    assert.equal(response.statusCode, status, path + ' ' + response.body);
  };
  try {
    await new LocalExecutor({ metadataStore: store }).run(
      new DAG({ dagId: 'valid', tasks: [task('work', () => 1)] }), { runId: 'run' });
    await request('logs/1?token=invalid', 400);
    await request('tries/999999', 404);
    await request('-1/tries/999999', 404);
  } finally { await api.close(); await store.close(); }
});
