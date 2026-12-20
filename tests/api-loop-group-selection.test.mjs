import assert from 'node:assert/strict';
import test from 'node:test';
import { AirflowApiServer, createSqliteMetadataStore, DAG, LocalExecutor, task, taskGroup } from '../dist/index.js';

test('group updates require matching coordinates for an enclosing loop pass', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
  const makeDag = (includeNew = false) => {
    const loop = taskGroup('loop', () => task('work', () => 1)).loop({
      maxIterations: 2, until: ({ index }) => index === 2,
    });
    const plain = taskGroup('plain', () => task('work', () => 2));
    const added = includeNew ? [taskGroup('added', () => task('work', () => 3))] : [];
    return new DAG({ dagId: 'group_selection', tasks: [loop, plain, ...added] });
  };
  const patch = async (group, query, body, status) => {
    const response = await api.app.inject({ method: 'PATCH',
      url: '/api/v2/dags/group_selection/dagRuns/run/taskGroupInstances/' + group + query,
      headers: { authorization: 'Bearer test' }, payload: body });
    assert.equal(response.statusCode, status, group + query + ': ' + response.body);
    return response.json();
  };
  try {
    const dag = makeDag();
    await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    const instance = (await store.listTaskInstances('group_selection', 'run'))
      .find((item) => item.taskId === 'loop.work' && item.regionIndex === 1);
    const region = { region_id: instance.regionId, region_index: 1 };
    const query = '?' + new URLSearchParams(region);
    await patch('loop', '?region_id=' + instance.regionId, { note: 'x' }, 400);
    await patch('loop', '?region_index=1', { note: 'x' }, 400);
    await patch('loop', query, { ...region, region_index: 2, note: 'x' }, 400);
    await patch('loop', '', { region_id: instance.regionId, note: 'x' }, 400);
    await patch('loop', query, { new_state: 'skipped', include_future: true }, 400);
    await patch('plain', query, { note: 'x' }, 400);
    await patch('loop', '?region_id=' + instance.regionId + '&region_index=99', { note: 'x' }, 404);
    const changed = await patch('loop', query, { ...region, note: 'Reviewed' }, 200);
    assert.ok(changed.total_entries >= 1);
    assert.equal((await store.getTaskInstance('group_selection', 'run', 'loop.work', -1, instance.regionId, 1)).note, 'Reviewed');
    await store.saveDagDefinition(makeDag(true).toDefinition());
    await patch('added', '', { note: 'x' }, 404);
  } finally { await api.close(); await store.close(); }
});
