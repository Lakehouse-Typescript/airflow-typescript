import assert from 'node:assert/strict';
import test from 'node:test';
import { AirflowApiServer, createSqliteMetadataStore, DAG, LocalExecutor, task, taskGroup } from '../dist/index.js';

test('bulk task changes report regional selections and concurrent changes', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
  const patch = async (actions, wildcard = false) => {
    const path = wildcard ? 'dags/~/dagRuns/~/taskInstances' : 'dags/bulk_tasks/dagRuns/run/taskInstances';
    const response = await api.app.inject({ method: 'PATCH', url: '/api/v2/' + path,
      headers: { authorization: 'Bearer test' }, payload: { actions } });
    assert.equal(response.statusCode, 200, response.body);
    return response.json();
  };
  const patchStore = store.patchTaskInstances;
  const deleteStore = store.deleteTaskInstance;
  try {
    const loop = taskGroup('loop', () => task('work', () => 1)).loop({
      maxIterations: 2, until: ({ index }) => index === 2,
    });
    const dag = new DAG({ dagId: 'bulk_tasks', tasks: [task('plain', () => 2), loop] });
    await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    const iteration = (await store.listTaskInstances('bulk_tasks', 'run'))
      .find((item) => item.taskId === 'loop.work' && item.regionIndex === 1);
    const region = { task_id: 'loop.work', region_id: iteration.regionId, region_index: 1 };

    let result = await patch([
      { action: 'update', entities: [{ task_id: 'loop.work' }] },
      { action: 'delete', entities: ['loop.work'] },
    ]);
    assert.equal(result.update.errors[0].status_code, 409);
    assert.equal(result.delete.errors[0].status_code, 409);
    result = await patch([
      { action: 'update', entities: [{ task_id: 'loop.work', region_id: iteration.regionId }] },
      { action: 'delete', entities: [{ task_id: 'loop.work', region_index: 1 }] },
    ]);
    assert.equal(result.update.errors[0].status_code, 400);
    assert.equal(result.delete.errors[0].status_code, 400);
    result = await patch([{ action: 'update', entities: [{ ...region, include_future: true }] }]);
    assert.equal(result.update.errors[0].status_code, 400);

    result = await patch([{ action: 'update', entities: [
      { ...region, dag_id: 'bulk_tasks', dag_run_id: 'run', note: 'Old' },
      { ...region, dag_id: 'bulk_tasks', dag_run_id: 'run', note: 'Reviewed' },
    ] }], true);
    assert.equal(result.update.success.length, 1);
    assert.equal((await store.getTaskInstance('bulk_tasks', 'run', 'loop.work', -1, iteration.regionId, 1)).note, 'Reviewed');

    result = await patch([{ action: 'delete', entities: [region] }]);
    assert.equal(result.delete.success.length, 1);
    assert.equal(await store.getTaskInstance('bulk_tasks', 'run', 'loop.work', -1, iteration.regionId, 1), null);
    assert.ok(await store.getTaskInstance('bulk_tasks', 'run', 'loop.work', -1, iteration.regionId, 2));

    for (const state of ['not_found', 'conflict']) {
      store.patchTaskInstances = async () => ({ state, taskInstances: [] });
      result = await patch([{ action: 'update', entities: [{ task_id: 'plain', note: 'x' }] }]);
      assert.equal(result.update.errors[0].status_code, state === 'not_found' ? 404 : 409);
      if (state === 'not_found') {
        result = await patch([{ action: 'update', action_on_non_existence: 'skip',
          entities: [{ task_id: 'plain', note: 'x' }] }]);
        assert.deepEqual(result.update.errors, []);
      }
      store.deleteTaskInstance = async () => state;
      result = await patch([{ action: 'delete', entities: ['plain'] }]);
      assert.equal(result.delete.errors[0].status_code, state === 'not_found' ? 404 : 409);
      if (state === 'not_found') {
        result = await patch([{ action: 'delete', action_on_non_existence: 'skip', entities: ['plain'] }]);
        assert.deepEqual(result.delete.errors, []);
      }
    }
  } finally {
    store.patchTaskInstances = patchStore;
    store.deleteTaskInstance = deleteStore;
    await api.close();
    await store.close();
  }
});
