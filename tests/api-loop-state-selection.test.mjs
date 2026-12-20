import assert from 'node:assert/strict';
import test from 'node:test';
import { AirflowApiServer, createSqliteMetadataStore, DAG, LocalExecutor, task, taskGroup } from '../dist/index.js';

test('regional state changes select the requested pass and downstream tasks', { timeout: 60_000 }, async () => {
  const store = createSqliteMetadataStore(':memory:');
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
  const loop = taskGroup('loop', () => {
    const first = task('first', () => 1);
    task('second', () => 2).dependsOn(first);
  }).loop({ maxIterations: 2, until: ({ index }) => index === 2 });
  const after = task('after', () => 3).dependsOn(loop);
  const dag = new DAG({ dagId: 'regional_changes', tasks: [loop, after] });
  const executor = new LocalExecutor({ metadataStore: store });
  const patch = async (run, path, region, payload) => {
    const query = new URLSearchParams({ region_id: region, region_index: '1' });
    const response = await api.app.inject({ method: 'PATCH',
      url: '/api/v2/dags/regional_changes/dagRuns/' + run + '/' + path + '?' + query,
      headers: { authorization: 'Bearer test' }, payload });
    assert.equal(response.statusCode, 200, response.body);
    return response.json();
  };
  try {
    for (const run of ['task', 'group']) {
      await executor.run(dag, { runId: run });
      const instances = await store.listTaskInstances(dag.dagId, run);
      const region = instances.find((item) => item.taskId === 'loop.first' && item.regionIndex === 1).regionId;
      const path = run === 'task' ? 'taskInstances/loop.first' : 'taskGroupInstances/loop';
      const unchanged = await patch(run, path, region, { note: null });
      assert.ok(unchanged.total_entries > 0);
      const changed = await patch(run, path, region, { new_state: 'skipped', include_downstream: true });
      assert.ok(changed.total_entries > 0);
      const saved = await store.listTaskInstances(dag.dagId, run);
      assert.equal(saved.find((item) => item.taskId === 'loop.first' && item.regionIndex === 1).state, 'skipped');
      assert.equal(saved.find((item) => item.taskId === 'loop.first' && item.regionIndex === 2).state, 'success');
      assert.equal(saved.find((item) => item.taskId === 'loop.second' && item.regionIndex === 1).state, 'skipped');
      assert.equal(saved.find((item) => item.taskId === 'after').state, 'skipped');
    }
  } finally { await api.close(); await store.close(); }
});
