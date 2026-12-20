import assert from 'node:assert/strict';
import test from 'node:test';
import { AirflowApiServer, branch, createSqliteMetadataStore, DAG, LocalExecutor, shortCircuit, task } from '../dist/index.js';

test('task descriptions expose control-flow operators and validate ordering', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
  const route = branch('route', () => 'work');
  const gate = shortCircuit('gate', () => true).dependsOn(route);
  const work = task('work', () => 1).dependsOn(gate);
  const dag = new DAG({ dagId: 'flow_descriptions', tasks: [route, gate, work] });
  const get = async (path, status = 200) => {
    const response = await api.app.inject({ method: 'GET', url: '/api/v2/dags/' + dag.dagId + '/' + path,
      headers: { authorization: 'Bearer test' } });
    assert.equal(response.statusCode, status, response.body);
    return response.json();
  };
  try {
    await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    const tasks = (await get('tasks')).tasks;
    assert.deepEqual(Object.fromEntries(tasks.map((item) => [item.task_id, item.operator_name])), {
      route: 'BranchPythonOperator', gate: 'ShortCircuitOperator', work: 'Task',
    });
    const query = new URLSearchParams({ cursor: '' });
    for (let i = 0; i < 11; i++) query.append('order_by', 'state');
    await get('dagRuns/run/taskInstances?' + query, 400);
  } finally { await api.close(); await store.close(); }
});
