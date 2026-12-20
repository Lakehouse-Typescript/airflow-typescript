import assert from 'node:assert/strict';
import test from 'node:test';
import { AirflowApiServer, createSqliteMetadataStore, DAG, LocalExecutor, task, taskGroup } from '../dist/index.js';
import { createTaskInstanceId } from '../dist/task-instance-id.js';

test('clear selects exact mapped executions, date windows and task groups', { timeout: 60_000 }, async () => {
  const store = createSqliteMetadataStore(':memory:');
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
  const source = task('source', () => [1, 2, 3]);
  const mapped = task('mapped', (_, args) => args.value).expand({ value: source.output });
  const group = taskGroup('group', () => task('report', () => 1).dependsOn(mapped));
  const dag = new DAG({ dagId: 'selection', schedule: '@daily', startDate: new Date('2026-01-01T00:00:00Z'),
    tasks: [source, mapped, group] });
  const clear = async (payload, status = 200) => {
    const response = await api.app.inject({ method: 'POST', url: '/api/v2/dags/selection/clearTaskInstances',
      headers: { authorization: 'Bearer test' }, payload });
    assert.equal(response.statusCode, status, JSON.stringify(payload) + ': ' + response.body);
    return response.json();
  };
  try {
    const executor = new LocalExecutor({ metadataStore: store });
    for (const day of [1, 2, 3]) {
      await executor.run(dag, { runId: 'run_' + day, logicalDate: new Date(`2026-01-0${day}T00:00:00Z`) });
    }
    await executor.run(dag, { runId: 'no_date', logicalDate: null });
    const mappedInstance = await store.getTaskInstance('selection', 'run_2', 'mapped', 1);
    const id = createTaskInstanceId(mappedInstance);
    const other = '00000000-0000-4000-8000-000000000000';
    const base = { dag_run_id: 'run_2', only_failed: false };
    const exact = await clear({ ...base, task_instance_ids: [id] });
    assert.deepEqual(exact.task_instances.map((item) => [item.task_id, item.map_index]), [['mapped', 1]]);
    const expansion = await clear({ ...base, task_instance_ids: [id], whole_expansion_ids: [id] });
    assert.deepEqual(expansion.task_instances.map((item) => item.map_index).sort(), [0, 1, 2]);
    const related = await clear({ ...base, task_instance_ids: [id], include_upstream: true, include_downstream: true });
    assert.deepEqual(related.task_instances.map((item) => item.task_id).sort(), ['group.report', 'mapped', 'source']);
    const allRuns = await clear({ ...base, task_group_id: 'group', include_past: true, include_future: true });
    assert.deepEqual(allRuns.task_instances.map((item) => item.dag_run_id).sort(), ['run_1', 'run_2', 'run_3']);
    const window = await clear({ start_date: '2026-01-02T00:00:00Z', end_date: '2026-01-03T00:00:00Z',
      task_ids: [['mapped', 2]], only_failed: false });
    assert.deepEqual(window.task_instances.map((item) => [item.dag_run_id, item.map_index]).sort(), [['run_2', 2], ['run_3', 2]]);
    await clear({ ...base, task_instance_ids: [id], task_ids: ['mapped'] }, 400);
    await clear({ ...base, task_instance_ids: [id], include_past: true }, 400);
    await clear({ ...base, task_instance_ids: [id], whole_expansion_ids: [other] }, 400);
    await clear({ ...base, whole_expansion_ids: [id] }, 400);
    await clear({ ...base, task_instance_ids: [other] }, 404);
    await clear({ ...base, task_ids: ['mapped'], task_group_id: 'group' }, 400);
    await clear({ ...base, task_group_id: 'missing' }, 400);
    await clear({ dag_run_id: 'no_date', include_future: true, only_failed: false }, 400);
    await clear({ start_date: '2026-01-03T00:00:00Z', end_date: '2026-01-01T00:00:00Z' }, 400);
    await clear({ start_date: '2026-01-01T00:00:00Z', include_future: true }, 400);
    await store.saveTaskInstance({ ...mappedInstance, state: 'running', endDate: null });
    await clear({ ...base, task_instance_ids: [id], prevent_running_task: true }, 409);
    const running = await clear({ ...base, only_running: true, task_ids: ['mapped'] });
    assert.deepEqual(running.task_instances.map((item) => item.map_index), [1]);
    await clear({ ...base, task_instance_ids: [id], dry_run: false }, 409);
    await store.saveTaskInstance(mappedInstance);
    const cleared = await clear({ ...base, task_instance_ids: [id], keep_task_state: true, dry_run: false, note: 'Review' });
    assert.equal(cleared.total_entries, 1);
    assert.equal((await store.getTaskInstance('selection', 'run_2', 'mapped', 1)).note, 'Review');
  } finally { await api.close(); await store.close(); }
});
