import assert from 'node:assert/strict';
import test from 'node:test';
import { AirflowApiServer, createSqliteMetadataStore, DAG, LocalExecutor, task } from '../dist/index.js';

test('task instance routes return attempts and validate mapped indices', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
  let attempts = 0;
  const retry = task('retry', () => {
    if (attempts++ === 0) throw new Error('Try again');
    return 'done';
  }, { retries: 1, retryDelayMs: 0 });
  const mapped = task('mapped', (_, { value }) => value).expand({ value: ['a', 'b'] });
  const dag = new DAG({ dagId: 'attempts', tasks: [retry, mapped] });
  const request = async (path, status = 200) => {
    const response = await api.app.inject({
      method: 'GET', url: '/api/v2/dags/attempts/dagRuns/run/taskInstances/' + path,
      headers: { authorization: 'Bearer test' },
    });
    assert.equal(response.statusCode, status, path + ': ' + response.body);
    return response.json();
  };
  try {
    const result = await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    assert.equal(result.dagRun.state, 'success');
    const history = await request('retry/tries');
    assert.equal(history.total_entries, 2);
    assert.equal((await request('retry/tries/1')).try_number, 1);
    assert.equal((await request('retry/-1/tries/2')).try_number, 2);
    assert.equal((await request('mapped/1')).map_index, 1);
    assert.ok(Array.isArray((await request('mapped/1/dependencies')).dependencies));
    await request('retry/tries/not-a-number', 400);
    await request('retry/-2/tries', 400);
    await request('retry/-2/tries/1', 400);
    await request('retry/-1/tries/nope', 400);
    await request('retry/-2/dependencies', 400);
    await request('retry/-2', 400);
    await request('retry/-1/tries/99', 404);
    await request('missing/-1', 404);
  } finally { await api.close(); await store.close(); }
});
