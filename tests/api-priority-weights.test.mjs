import assert from 'node:assert/strict';
import test from 'node:test';
import { AirflowApiServer, createSqliteMetadataStore, DAG, LocalExecutor, task } from '../dist/index.js';

test('task instance priority weights follow the dependency graph and clamp to integer limits', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
  const root = task('root', () => 1, { priorityWeight: 3, weightRule: 'downstream' });
  const left = task('left', () => 1, { priorityWeight: 5, weightRule: 'upstream' }).dependsOn(root);
  const right = task('right', () => 1, { priorityWeight: 7, weightRule: 'absolute' }).dependsOn(root);
  const leaf = task('leaf', () => 1, { priorityWeight: 11, weightRule: 'downstream' }).dependsOn(left, right);
  const high = task('high', () => 1, { priorityWeight: 2_147_483_647, weightRule: 'downstream' });
  const highChild = task('high_child', () => 1, { priorityWeight: 2 }).dependsOn(high);
  const low = task('low', () => 1, { priorityWeight: -2_147_483_648, weightRule: 'downstream' });
  const lowChild = task('low_child', () => 1, { priorityWeight: -2 }).dependsOn(low);
  const dag = new DAG({ dagId: 'weights', tasks: [root, left, right, leaf, high, highChild, low, lowChild] });
  try {
    await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    const response = await api.app.inject({ method: 'GET', url: '/api/v2/dags/weights/dagRuns/run/taskInstances',
      headers: { authorization: 'Bearer test' } });
    assert.equal(response.statusCode, 200, response.body);
    const weights = Object.fromEntries(response.json().task_instances.map((item) => [item.task_id, item.priority_weight]));
    assert.deepEqual(weights, { root: 26, left: 8, right: 7, leaf: 11, high: 2_147_483_647,
      high_child: 2, low: -2_147_483_648, low_child: -2 });
  } finally { await api.close(); await store.close(); }
});
