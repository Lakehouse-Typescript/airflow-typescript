import assert from 'node:assert/strict';
import test from 'node:test';
import { AirflowApiServer, createSqliteMetadataStore, DAG, LocalExecutor, task, taskGroup } from '../dist/index.js';

test('mapped and loop task updates select the requested instances', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
  const mapped = task('mapped', (_, { value }) => value).expand({ value: [1, 2, 3] });
  const loop = taskGroup('loop', () => task('work', () => 1)).loop({
    maxIterations: 2, until: ({ index }) => index === 2,
  });
  const dag = new DAG({ dagId: 'mutations', tasks: [mapped, loop, task('plain', () => 1)] });
  const root = 'dags/mutations/dagRuns/run/';
  const request = async (method, path, payload, status = 200) => {
    const response = await api.app.inject({ method, url: '/api/v2/' + root + path,
      headers: { authorization: 'Bearer test' }, ...(payload === undefined ? {} : { payload }) });
    assert.equal(response.statusCode, status, path + ': ' + response.body);
    return response.json();
  };
  try {
    await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    const iteration = (await store.listTaskInstances('mutations', 'run'))
      .find((item) => item.taskId === 'loop.work' && item.regionIndex === 1);
    assert.ok(iteration.regionId);
    const region = { region_id: iteration.regionId, region_index: 1 };
    const query = new URLSearchParams(region).toString();
    const list = await request('GET', 'taskInstances/mapped/listMapped?limit=1&offset=1&order_by=-map_index');
    assert.equal(list.total_entries, 3);
    assert.equal(list.task_instances[0].map_index, 1);
    await request('GET', 'taskInstances/plain/listMapped', undefined, 404);
    await request('GET', 'taskInstances/missing/listMapped', undefined, 404);
    const preview = await request('PATCH', 'taskInstances/mapped/1/dry_run', { new_state: 'skipped' });
    assert.equal(preview.total_entries, 1);
    assert.equal(preview.task_instances[0].map_index, 1);
    await request('PATCH', 'taskInstances/mapped/1/dry_run?map_index=2', { new_state: 'skipped' }, 400);
    await request('PATCH', 'taskInstances/mapped/1?map_index=2', { new_state: 'skipped' }, 400);
    await request('PATCH', 'taskInstances/mapped/not-a-number', { new_state: 'skipped' }, 400);
    await request('PATCH', 'taskInstances/loop.work', { new_state: 'skipped' }, 400);
    await request('PATCH', 'taskInstances/loop.work?' + query, { ...region, region_index: 2, note: 'x' }, 400);
    await request('PATCH', 'taskInstances/loop.work', { region_id: iteration.regionId, note: 'x' }, 400);
    await request('PATCH', 'taskInstances/loop.work?' + query, { new_state: 'skipped', include_past: true }, 400);
    const changed = await request('PATCH', 'taskInstances/loop.work?' + query, { note: 'Reviewed' });
    assert.equal(changed.total_entries, 1);
    assert.equal((await store.getTaskInstance('mutations', 'run', 'loop.work', -1, iteration.regionId, 1)).note, 'Reviewed');
    await request('PATCH', 'taskGroupInstances/loop', { new_state: 'skipped' }, 400);
    await request('PATCH', 'taskGroupInstances/loop?region_id=missing&region_index=1', { note: 'x' }, 404);
    const group = await request('PATCH', 'taskGroupInstances/loop?' + query, { ...region, note: 'Group review' });
    assert.ok(group.total_entries >= 1);
    const bulk = await request('PATCH', 'taskInstances', { actions: [
      { action: 'update', entities: [{ task_id: 'loop.work', note: 'x' }] },
      { action: 'update', entities: [{ task_id: 'loop.work', region_id: iteration.regionId, note: 'x' }] },
      { action: 'update', entities: [{ task_id: 'mapped', map_index: 2, note: 'Mapped review' }] },
      { action: 'delete', entities: ['loop.work', { task_id: 'loop.work', region_index: 1 },
        { task_id: 'mapped', map_index: 0 }, 'missing'] },
    ] });
    assert.deepEqual(bulk.update.errors.map((error) => error.status_code), [409, 400]);
    assert.equal(bulk.update.success.length, 1);
    assert.deepEqual(bulk.delete.errors.map((error) => error.status_code), [409, 400, 404]);
    assert.equal(bulk.delete.success.length, 1);
    assert.equal((await store.getTaskInstance('mutations', 'run', 'mapped', 2)).note, 'Mapped review');
    assert.equal(await store.getTaskInstance('mutations', 'run', 'mapped', 0), null);
  } finally { await api.close(); await store.close(); }
});
