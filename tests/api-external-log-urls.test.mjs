import assert from 'node:assert/strict';
import test from 'node:test';
import { AirflowApiServer, createSqliteMetadataStore, DAG, LocalExecutor, task } from '../dist/index.js';

test('external log URLs resolve against the requested task attempt', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const makeApi = (externalLogUrlProvider) => new AirflowApiServer({ metadataStore: store, apiToken: 'test',
    logger: false, ...(externalLogUrlProvider === undefined ? {} : { externalLogUrlProvider }) });
  const plain = makeApi();
  const supported = makeApi(({ dagRun, dagRunConf, taskInstance, tryNumber }) => {
    assert.equal(dagRun.runId, 'run');
    assert.equal(dagRunConf.region, 'eu');
    assert.equal(taskInstance.taskId, 'work');
    return `https://logs.example/${taskInstance.taskId}/${tryNumber}`;
  });
  const unavailable = makeApi(() => null);
  const invalid = makeApi(() => 123);
  const get = async (api, suffix, status) => {
    const response = await api.app.inject({ method: 'GET',
      url: '/api/v2/dags/logs/dagRuns/run/taskInstances/' + suffix,
      headers: { authorization: 'Bearer test' } });
    assert.equal(response.statusCode, status, response.body);
    return response.json();
  };
  try {
    await new LocalExecutor({ metadataStore: store }).run(new DAG({ dagId: 'logs', tasks: [task('work', () => 1)] }),
      { runId: 'run', params: { region: 'eu' } });
    const attempt = (await store.getTaskInstance('logs', 'run', 'work', -1)).tryNumber;
    const path = 'work/externalLogUrl/' + attempt;
    await get(plain, path, 400);
    assert.deepEqual(await get(supported, path, 200), { url: 'https://logs.example/work/' + attempt });
    await get(supported, 'missing/externalLogUrl/' + attempt, 404);
    await get(supported, 'work/externalLogUrl/0', 400);
    await get(supported, path + '?map_index=-2', 400);
    await get(unavailable, path, 400);
    await get(invalid, path, 500);
  } finally {
    for (const api of [plain, supported, unavailable, invalid]) await api.close();
    await store.close();
  }
  assert.throws(() => makeApi('invalid'), /must be a function/);
});
