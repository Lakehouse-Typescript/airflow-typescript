import assert from 'node:assert/strict';
import test from 'node:test';
import { AirflowApiServer, createSqliteMetadataStore, DAG, LocalExecutor, task, taskGroup } from '../dist/index.js';

test('task deletion selects a mapped instance and requires a loop region', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
  const source = task('source', () => [10, 20]);
  const mapped = task('mapped', (_, { value }) => value).expand({ value: source.output });
  const loop = taskGroup('loop', () => task('work', () => 1)).loop({
    maxIterations: 2, until: ({ index }) => index === 2,
  });
  const dag = new DAG({ dagId: 'delete_tasks', tasks: [source, mapped, loop] });
  const request = async (path, status) => {
    const response = await api.app.inject({ method: 'DELETE',
      url: '/api/v2/dags/' + path, headers: { authorization: 'Bearer test' } });
    assert.equal(response.statusCode, status, path + ': ' + response.body);
  };
  const root = 'delete_tasks/dagRuns/run/taskInstances/';
  try {
    await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    await request('missing/dagRuns/run/taskInstances/mapped', 404);
    await request('delete_tasks/dagRuns/missing/taskInstances/mapped', 404);
    await request(root + 'missing', 404);
    await request(root + 'mapped?map_index=99', 404);
    await request(root + 'mapped?map_index=-2', 400);
    await request(root + 'loop.work', 400);
    const iteration = (await store.listTaskInstances('delete_tasks', 'run'))
      .find((item) => item.taskId === 'loop.work' && item.regionIndex === 1);
    assert.ok(iteration?.regionId);
    await request(root + 'loop.work?region_id=' + encodeURIComponent(iteration.regionId), 400);
    await request(root + 'loop.work?region_id=' + encodeURIComponent(iteration.regionId) + '&region_index=1', 200);
    assert.equal(await store.getTaskInstance('delete_tasks', 'run', 'loop.work', -1, iteration.regionId, 1), null);
    const deleteInstance = store.deleteTaskInstance.bind(store);
    store.deleteTaskInstance = (instance) => deleteInstance({ ...instance, tryNumber: instance.tryNumber + 1 });
    await request(root + 'mapped?map_index=0', 409);
    store.deleteTaskInstance = deleteInstance;
    await request(root + 'mapped?map_index=0', 200);
    assert.equal(await store.getTaskInstance('delete_tasks', 'run', 'mapped', 0), null);
    assert.equal((await store.getTaskInstance('delete_tasks', 'run', 'mapped', 1)).result, 20);
    await request(root + 'mapped?map_index=0', 404);
    store.deleteTaskInstance = async () => 'not_found';
    await request(root + 'mapped?map_index=1', 404);
    store.deleteTaskInstance = deleteInstance;
    const replacement = new DAG({ dagId: dag.dagId, tasks: [task('other', () => 1)] });
    await store.saveDagDefinition(replacement.toDefinition());
    await request(root + 'mapped?map_index=1', 404);
  } finally { await api.close(); await store.close(); }
});
