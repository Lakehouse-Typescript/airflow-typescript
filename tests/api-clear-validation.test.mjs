import assert from 'node:assert/strict';
import test from 'node:test';
import { AirflowApiServer, createSqliteMetadataStore, CronPartitionTimetable, DAG, LocalExecutor, task } from '../dist/index.js';
import { createTaskInstanceId } from '../dist/task-instance-id.js';

test('clear endpoints validate selectors and preserve partition changes on conflicts', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
  const clearInstances = store.clearTaskInstances;
  const post = async (dagId, action, payload, status = 200) => {
    const response = await api.app.inject({ method: 'POST', url: `/api/v2/dags/${dagId}/${action}`,
      headers: { authorization: 'Bearer test' }, payload });
    assert.equal(response.statusCode, status, JSON.stringify(payload) + ': ' + response.body);
    return response.json();
  };
  try {
    const dag = new DAG({ dagId: 'clear_validation', schedule: new CronPartitionTimetable('@daily'),
      tasks: [task('work', () => 1), task('other', () => 2)] });
    const executor = new LocalExecutor({ metadataStore: store });
    for (const day of [1, 2]) {
      const date = new Date(`2026-01-0${day}T00:00:00Z`);
      await executor.run(dag, { runId: 'run_' + day, logicalDate: date, partitionDate: date, partitionKey: 'day_' + day });
    }
    await executor.run(dag, { runId: 'unpartitioned', logicalDate: null });
    const id = createTaskInstanceId(await store.getTaskInstance(dag.dagId, 'run_1', 'work'));
    const clear = (body, status = 200, dagId = dag.dagId) => post(dagId, 'clearTaskInstances', body, status);
    await clear({}, 400);
    await clear({ dag_run_id: 'run_1', start_date: '2026-01-01T00:00:00Z' }, 400);
    await clear({ dag_run_id: 'run_1', task_instance_ids: [id, id.toUpperCase()] }, 400);
    await clear({ dag_run_id: 'run_1' }, 404, 'missing');
    await clear({ dag_run_id: 'missing' }, 404);
    const all = await clear({ dag_run_id: 'run_1', only_failed: false });
    assert.deepEqual(all.task_instances.map((item) => item.task_id).sort(), ['other', 'work']);

    const partitions = (body, status = 200, dagId = dag.dagId) => post(dagId, 'clearPartitions', body, status);
    await partitions({}, 404, 'missing');
    await partitions({ partition_date_start: '2026-01-02T00:00:00Z', partition_date_end: '2026-01-01T00:00:00Z' }, 400);
    assert.equal((await partitions({})).dag_runs_cleared, 2);
    const bulk = (body, status = 200, dagId = dag.dagId) => post(dagId, 'clearDagRuns', body, status);
    await bulk({ dry_run: 'invalid' }, 422);
    await bulk({ dag_runs: [{ dag_run_id: 'run' }] }, 404, 'missing');
    assert.equal((await partitions({ partition_key: 'day_1', clear_task_instances: true })).task_instances_cleared, 2);
    for (const [state, status] of [['not_found', 404], ['conflict', 409], ['pending', 202]]) {
      store.clearTaskInstances = async () => ({ state, taskInstances: [] });
      await partitions({ run_id: 'run_1', clear_task_instances: true, dry_run: false }, status);
      if (state !== 'pending') assert.equal((await store.getDagRun(dag.dagId, 'run_1')).partitionKey, 'day_1');
    }
    assert.equal((await store.getDagRun(dag.dagId, 'run_1')).partitionKey, null);
    assert.equal((await store.getDagRun(dag.dagId, 'run_2')).partitionKey, 'day_2');
    store.clearTaskInstances = async () => ({ state: 'not_found', taskInstances: [] });
    await clear({ dag_run_id: 'run_1', dry_run: false }, 404);
  } finally {
    store.clearTaskInstances = clearInstances;
    await api.close();
    await store.close();
  }
});
