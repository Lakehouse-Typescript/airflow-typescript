import assert from 'node:assert/strict';
import test from 'node:test';
import { AirflowApiServer, createSqliteMetadataStore, DAG, LocalExecutor, task, taskGroup } from '../dist/index.js';

test('task collections filter regions and nullable map labels', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
  const loop = taskGroup('loop', () => task('work', () => 1))
    .loop({ maxIterations: 2, until: ({ index }) => index === 2 });
  const dag = new DAG({ dagId: 'region_collection', tasks: [loop, task('plain', () => 2)] });
  const list = async (query, expected = 200) => {
    const response = await api.app.inject({ method: 'GET',
      url: '/api/v2/dags/region_collection/dagRuns/run/taskInstances?' + new URLSearchParams(query),
      headers: { authorization: 'Bearer test' } });
    assert.equal(response.statusCode, expected, response.body);
    return response.json();
  };
  try {
    await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    const instances = await store.listTaskInstances(dag.dagId, 'run');
    const first = instances.find((item) => item.taskId === 'loop.work' && item.regionIndex === 1);
    const region = first.regionId;
    const entries = async (query) => (await list(query)).task_instances;
    assert.deepEqual((await entries({ task_id: 'loop.work', region_id: region, region_index: '1' }))
      .map((item) => [item.task_id, item.region_index]), [['loop.work', 1]]);
    assert.deepEqual((await entries({ task_id: 'loop.work', region_id: region, region_index: '2' }))
      .map((item) => [item.task_id, item.region_index]), [['loop.work', 2]]);
    assert.equal((await entries({ region_id: '00000000-0000-4000-8000-000000000000' })).length, 0);
    assert.equal((await entries({ region_id: region, region_index: '99' })).length, 0);
    assert.equal((await entries({ rendered_map_index_pattern: 'missing' })).length, 0);
    assert.equal((await entries({ rendered_map_index_pattern: '~' })).length, instances.length);
    assert.equal((await entries({ rendered_map_index_prefix_pattern: ' ' })).length, instances.length);
    await list({ region_index: '1' }, 400);
    const sorted = await entries({ order_by: 'rendered_map_index' });
    assert.equal(sorted.length, instances.length);
  } finally { await api.close(); await store.close(); }
});
