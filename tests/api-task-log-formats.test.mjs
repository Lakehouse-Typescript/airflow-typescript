import assert from 'node:assert/strict';
import test from 'node:test';
import { AirflowApiServer, createSqliteMetadataStore, DAG, LocalExecutor, task } from '../dist/index.js';

test('task logs support pagination, full content and NDJSON', { timeout: 30_000 }, async () => {
  const store = createSqliteMetadataStore(':memory:');
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
  const base = '/api/v2/dags/log_formats/dagRuns/run/taskInstances/work/logs/';
  const get = (path, accept) => api.app.inject({ method: 'GET', url: base + path,
    headers: { authorization: 'Bearer test', ...(accept === undefined ? {} : { accept }) } });
  try {
    const dag = new DAG({ dagId: 'log_formats', tasks: [task('work', () => 1)] });
    const result = await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    const attempt = result.taskInstances[0].tryNumber;
    for (let index = 0; index < 102; index++) {
      await store.appendTaskInstanceLog(dag.dagId, 'run', 'work', -1, attempt,
        index % 2 === 0 ? 'stdout' : 'stderr', 'line ' + index + '\n');
    }
    const first = await get(String(attempt));
    assert.equal(first.statusCode, 200, first.body);
    const page = first.json();
    assert.equal(page.content.length, 100);
    assert.ok(page.continuation_token);
    const second = await get(attempt + '?token=' + page.continuation_token);
    assert.deepEqual(second.json(), { content: ['line 100\n', 'line 101\n'], continuation_token: null });

    const ndjson = await get(attempt + '?full_content=true', 'application/x-ndjson');
    assert.match(ndjson.headers['content-type'], /application\/x-ndjson/);
    const records = ndjson.body.trim().split('\n').map(JSON.parse);
    assert.equal(records.length, 102);
    assert.deepEqual(records[101], { content: 'line 101\n' });
    const empty = await get(attempt + '?token=999999999', 'application/x-ndjson');
    assert.equal(empty.body, '');
    assert.equal((await get('invalid')).statusCode, 400);
    assert.equal((await get(attempt + '?token=invalid')).statusCode, 400);
  } finally { await api.close(); await store.close(); }
});
