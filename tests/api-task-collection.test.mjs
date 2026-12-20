import assert from 'node:assert/strict';
import test from 'node:test';
import { AirflowApiServer, createSqliteMetadataStore, DAG, LocalExecutor, skipTask, task, taskGroup } from '../dist/index.js';

test('task collections filter and page through mapped executions in either direction', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
  const source = task('source', () => ['alpha', 'beta', 'gamma']);
  const mapped = task('mapped', (_, args) => args.value, {
    taskDisplayName: 'Mapped item', mapIndexTemplate: '{{ task.parameters.value }}', pool: 'default_pool', queue: 'reports',
  }).expand({ value: source.output });
  const group = taskGroup('reports', () => task('finish', () => 'done', {
    taskDisplayName: 'Final report',
  }).dependsOn(mapped));
  const dag = new DAG({ dagId: 'collection', tasks: [source, mapped, group] });
  const get = async (query, status = 200, run = 'run_a') => {
    const response = await api.app.inject({ method: 'GET',
      url: '/api/v2/dags/collection/dagRuns/' + run + '/taskInstances?' + new URLSearchParams(query),
      headers: { authorization: 'Bearer test' } });
    assert.equal(response.statusCode, status, query.toString() + ': ' + response.body);
    return response.json();
  };
  try {
    const executor = new LocalExecutor({ metadataStore: store });
    await executor.run(dag, { runId: 'run_a', logicalDate: new Date('2026-01-01') });
    await executor.run(dag, { runId: 'run_b', logicalDate: null });
    const query = { cursor: '', limit: '2', order_by: 'map_index' };
    const first = await get(query);
    assert.equal(first.total_entries, 5);
    assert.ok(first.next_cursor);
    assert.equal(first.previous_cursor, null);
    const second = await get({ ...query, cursor: first.next_cursor });
    assert.ok(second.next_cursor);
    assert.ok(second.previous_cursor);
    const last = await get({ ...query, cursor: second.next_cursor });
    assert.equal(last.next_cursor, null);
    const back = await get({ ...query, cursor: second.previous_cursor });
    assert.deepEqual(back.task_instances.map((item) => item.id), first.task_instances.map((item) => item.id));
    assert.equal(new Set([...first.task_instances, ...second.task_instances, ...last.task_instances]
      .map((item) => item.id)).size, 5);
    assert.equal((await get({ task_display_name_prefix_pattern: 'Mapped' })).total_entries, 3);
    assert.equal((await get({ task_group_id: 'reports' })).total_entries, 1);
    assert.equal((await get({ dag_id_pattern: 'missing|collection', run_id_prefix_pattern: 'run_' })).total_entries, 5);
    assert.equal((await get({ queue_name_prefix_pattern: 'report', pool_name_pattern: 'default' })).total_entries, 3);
    assert.equal((await get({ rendered_map_index_prefix_pattern: 'a' })).total_entries, 1);
    assert.equal((await get({ operator_name_prefix_pattern: 'Task', version_number: '1' })).total_entries, 5);
    assert.equal((await get({ logical_date_gte: '2025-01-01T00:00:00Z', duration_gte: '0' })).total_entries, 5);
    assert.equal((await get({ cursor: '', order_by: 'logical_date', limit: '3' }, 200, '~')).total_entries, 10);
    await get({ cursor: 'invalid!' }, 400);
    await get({ cursor: first.next_cursor, order_by: 'state' }, 400);
    await get({ cursor: '', limit: '0' }, 400);
    await get({ iteration: '1' }, 400);
    await get({ region_index: '1' }, 400);
    await get({ loop_id: 'loop' }, 400, '~');
    await get({ state: 'invalid' }, 422);
    await get({ order_by: 'unsupported' }, 400);
    const wildcard = await api.app.inject({ method: 'GET',
      url: '/api/v2/dags/~/dagRuns/run_a/taskInstances', headers: { authorization: 'Bearer test' } });
    assert.equal(wildcard.statusCode, 400, wildcard.body);
    const mappedPath = '/api/v2/dags/collection/dagRuns/run_a/taskInstances/mapped/listMapped';
    for (const [query, status] of [['state=invalid', 422], ['order_by=unsupported', 400]]) {
      const response = await api.app.inject({ method: 'GET', url: mappedPath + '?' + query,
        headers: { authorization: 'Bearer test' } });
      assert.equal(response.statusCode, status, response.body);
    }
    await get({}, 404, 'missing');
  } finally { await api.close(); await store.close(); }
});

test('start-date filters exclude tasks skipped before starting', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
  const root = task('root', () => skipTask('not needed'));
  const skipped = task('skipped', () => assert.fail('skipped task ran')).dependsOn(root);
  const dag = new DAG({ dagId: 'date_filters', tasks: [root, skipped, task('completed', () => 'done')] });
  try {
    await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    const instance = await store.getTaskInstance(dag.dagId, 'run', 'skipped');
    assert.equal(instance.startDate, null);
    assert.ok(instance.endDate instanceof Date);
    const query = new URLSearchParams({ start_date_gte: '2020-01-01T00:00:00Z' });
    const response = await api.app.inject({ method: 'GET',
      url: '/api/v2/dags/date_filters/dagRuns/run/taskInstances?' + query,
      headers: { authorization: 'Bearer test' } });
    assert.equal(response.statusCode, 200, response.body);
    assert.deepEqual(response.json().task_instances.map((item) => item.task_id).sort(), ['completed', 'root']);
  } finally { await api.close(); await store.close(); }
});
