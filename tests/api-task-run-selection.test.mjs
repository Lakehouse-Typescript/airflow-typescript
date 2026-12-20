import assert from 'node:assert/strict';
import test from 'node:test';
import { AirflowApiServer, createSqliteMetadataStore, DAG, LocalExecutor, task } from '../dist/index.js';

test('task updates select past and future runs and report concurrent changes', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
  const patchInstances = store.patchTaskInstances;
  const patch = async (body, status = 200) => {
    const response = await api.app.inject({ method: 'PATCH',
      url: '/api/v2/dags/selection/dagRuns/run_2/taskInstances/middle',
      headers: { authorization: 'Bearer test' }, payload: body });
    assert.equal(response.statusCode, status, response.body);
    return response.json();
  };
  try {
    const first = task('first', () => 1);
    const middle = task('middle', () => 2).dependsOn(first);
    const last = task('last', () => 3).dependsOn(middle);
    const dag = new DAG({ dagId: 'selection', schedule: '@daily', startDate: new Date('2026-01-01T00:00:00Z'),
      tasks: [first, middle, last] });
    const executor = new LocalExecutor({ metadataStore: store });
    for (const day of [1, 2, 3]) {
      await executor.run(dag, { runId: 'run_' + day, logicalDate: new Date(`2026-01-0${day}T00:00:00Z`) });
    }
    await executor.run(dag, { runId: 'undated' });
    const selection = { new_state: 'skipped', include_past: true, include_future: true,
      include_upstream: true, include_downstream: true };
    const changed = await patch(selection);
    assert.equal(changed.total_entries, 1);
    for (const day of [1, 2, 3]) {
      assert.ok((await store.listTaskInstances('selection', 'run_' + day)).every((item) => item.state === 'skipped'));
    }
    assert.ok((await store.listTaskInstances('selection', 'undated')).every((item) => item.state === 'success'));
    for (const [state, status] of [['not_found', 404], ['conflict', 409]]) {
      store.patchTaskInstances = async () => ({ state, taskInstances: [] });
      await patch({ note: 'review' }, status);
    }
    store.patchTaskInstances = patchInstances;
    await store.saveDagDefinition(new DAG({ dagId: 'selection', tasks: [task('first', () => 1)] }).toDefinition());
    await patch({ note: 'review' }, 404);
  } finally {
    store.patchTaskInstances = patchInstances;
    await api.close();
    await store.close();
  }
});
