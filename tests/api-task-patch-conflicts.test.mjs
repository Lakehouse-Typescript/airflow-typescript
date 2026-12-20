import assert from 'node:assert/strict';
import test from 'node:test';
import { AirflowApiServer, createSqliteMetadataStore, DAG, LocalExecutor, task, taskGroup } from '../dist/index.js';

test('task and group patches report missing, inconsistent and changed selections', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
  const originalPatch = store.patchTaskInstances;
  const request = async (path, payload, status) => {
    const response = await api.app.inject({ method: 'PATCH', url: '/api/v2/' + path,
      headers: { authorization: 'Bearer test' }, payload });
    assert.equal(response.statusCode, status, path + ': ' + response.body);
    return response.json();
  };
  const root = 'dags/patches/dagRuns/run';
  try {
    const group = taskGroup('group', () => task('work', () => 1));
    const dag = new DAG({ dagId: 'patches', tasks: [task('plain', () => 2), group] });
    await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    const single = root + '/taskInstances/plain';
    const grouped = root + '/taskGroupInstances/group';
    const singlePreview = await request(single + '/dry_run', { new_state: 'skipped' }, 200);
    assert.deepEqual(singlePreview.task_instances.map((item) => item.task_id), ['plain']);
    const groupPreview = await request(grouped + '/dry_run', { new_state: 'skipped' }, 200);
    assert.deepEqual(groupPreview.task_instances.map((item) => item.task_id), ['group.work']);
    await request(single, { note: 'Reviewed' }, 200);
    const unchanged = await request(single + '?update_mask=new_state', { note: 'Ignored' }, 200);
    assert.equal(unchanged.task_instances[0].note, 'Reviewed');
    const preview = await request(single + '/dry_run?update_mask=new_state', { note: 'Ignored' }, 200);
    assert.equal(preview.task_instances[0].note, 'Reviewed');
    await request(single + '?update_mask=note', { note: '' }, 200);
    assert.equal((await store.getTaskInstance('patches', 'run', 'plain')).note, null);
    await request('dags/missing/dagRuns/run/taskInstances/plain', { note: 'x' }, 404);
    await request('dags/patches/dagRuns/missing/taskInstances/plain', { note: 'x' }, 404);
    await request(root + '/taskInstances/missing', { note: 'x' }, 404);
    await request(root + '/taskInstances/missing/-1/dry_run', { note: 'x' }, 404);
    await request(root + '/taskGroupInstances/missing/dry_run', { note: 'x' }, 404);
    await request(single + '/3', { note: 'x' }, 404);
    for (const path of [single, grouped]) {
      await request(path + '?region_id=loop', { note: 'x' }, 400);
      await request(path + '?region_index=1', { note: 'x' }, 400);
      await request(path, { region_id: 'loop', note: 'x' }, 400);
      await request(path + '?region_id=loop&region_index=1',
        { region_id: 'other', region_index: 1, note: 'x' }, 400);
      await request(path + '?region_id=loop&region_index=1', { include_future: true, note: 'x' }, 400);
    }
    await request(grouped + '?region_id=missing&region_index=1', { note: 'x' }, 404);
    for (const state of ['not_found', 'conflict']) {
      store.patchTaskInstances = async () => ({ state, taskInstances: [] });
      for (const path of [single, grouped]) {
        await request(path, { note: 'x' }, state === 'not_found' ? 404 : 409);
      }
    }
    assert.equal((await store.getTaskInstance('patches', 'run', 'plain')).note, null);
    store.patchTaskInstances = originalPatch;
    const updatedDag = new DAG({ dagId: 'patches', tasks: [taskGroup('group', () => task('work', () => 1))] });
    await store.saveDagDefinition(updatedDag.toDefinition());
    await request(single, { note: 'removed task' }, 404);
  } finally {
    store.patchTaskInstances = originalPatch;
    await api.close();
    await store.close();
  }
});

test('regional patches use the run version when the current DAG changes', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
  const attachVersions = store.attachDagRunVersions;
  const patch = async (query, status) => {
    const response = await api.app.inject({ method: 'PATCH',
      url: '/api/v2/dags/versioned_patch/dagRuns/run/taskInstances/loop.work' + query,
      headers: { authorization: 'Bearer test' }, payload: { note: 'Reviewed' } });
    assert.equal(response.statusCode, status, response.body);
    return response.json();
  };
  try {
    const loop = taskGroup('loop', () => task('work', () => 1)).loop({ maxIterations: 1 });
    const dag = new DAG({ dagId: 'versioned_patch', tasks: [loop] });
    await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    const instance = (await store.listTaskInstances(dag.dagId, 'run'))
      .find((item) => item.taskId === 'loop.work' && item.regionIndex === 1);
    const query = '?' + new URLSearchParams({ region_id: instance.regionId, region_index: '1' });
    await store.saveDagDefinition(new DAG({ dagId: dag.dagId, tasks: [task('loop.work', () => 2)] }).toDefinition());
    assert.match((await patch('', 400)).detail, /Select a region/);
    await store.saveDagDefinition(new DAG({ dagId: dag.dagId, tasks: [task('replacement', () => 3)] }).toDefinition());
    store.attachDagRunVersions = async (records) => records.map((record) => ({ ...record, dagVersions: [] }));
    assert.match((await patch(query, 404)).detail, /Task id loop\.work was not found/);
    store.attachDagRunVersions = attachVersions;
    await patch(query, 200);
    assert.equal((await store.getTaskInstance(dag.dagId, 'run', 'loop.work', -1, instance.regionId, 1)).note, 'Reviewed');
  } finally {
    store.attachDagRunVersions = attachVersions;
    await api.close();
    await store.close();
  }
});
