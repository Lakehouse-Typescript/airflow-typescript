import assert from 'node:assert/strict';
import test from 'node:test';
import { AirflowApiServer, createSqliteMetadataStore, DAG, LocalExecutor, task } from '../dist/index.js';

test('task state endpoints enforce byte limits and report missing entries', async () => {
  const limit = 'AIRFLOW__STATE_STORE__MAX_VALUE_STORAGE_BYTES';
  const previous = process.env[limit];
  const store = createSqliteMetadataStore(':memory:');
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
  const base = '/api/v2/dags/state_limits/dagRuns/run/taskInstances/work/state-store';
  const request = async (method, suffix, status, payload) => {
    const response = await api.app.inject({ method, url: base + suffix, headers: { authorization: 'Bearer test' },
      ...(payload === undefined ? {} : { payload }) });
    assert.equal(response.statusCode, status, method + ' ' + suffix + ': ' + response.body);
    return response.body ? response.json() : null;
  };
  try {
    await new LocalExecutor({ metadataStore: store }).run(
      new DAG({ dagId: 'state_limits', tasks: [task('work', () => 1)] }), { runId: 'run' });
    process.env[limit] = '5';
    await request('PUT', '/checkpoint', 204, { value: 'é' });
    await request('PUT', '/checkpoint', 422, { value: 'éé' });
    await request('PATCH', '/checkpoint', 422, { value: 'éé' });
    assert.equal((await request('GET', '/checkpoint', 200)).value, 'é');
    await request('PATCH', '/checkpoint', 200, { value: 'ok' });
    await request('PATCH', '/missing', 404, { value: 1 });
    await request('GET', '/missing', 404);
    assert.equal((await request('GET', '', 200)).total_entries, 1);
    for (const invalidLimit of ['', 'invalid', '-1']) {
      process.env[limit] = invalidLimit;
      await request('PUT', '/checkpoint', 500, { value: 'ok' });
    }
    assert.equal((await request('GET', '/checkpoint', 200)).value, 'ok');
    process.env[limit] = '0';
    await request('PUT', '/other', 204, { value: 'a longer value' });
    await request('DELETE', '/checkpoint', 204);
    await request('DELETE', '', 204);
    assert.equal((await request('GET', '', 200)).total_entries, 0);
  } finally {
    if (previous === undefined) delete process.env[limit]; else process.env[limit] = previous;
    await api.close();
    await store.close();
  }
});
