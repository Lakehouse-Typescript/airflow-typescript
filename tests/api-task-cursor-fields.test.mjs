import assert from 'node:assert/strict';
import test from 'node:test';
import { encode } from '@msgpack/msgpack';
import { AirflowApiServer, createSqliteMetadataStore, DAG, LocalExecutor, task } from '../dist/index.js';

test('task cursors round-trip every supported ordering field', { timeout: 30_000 }, async () => {
  const store = createSqliteMetadataStore(':memory:');
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
  const mapped = task('mapped', (_, { value }) => value, { mapIndexTemplate: '{{ task.parameters.value }}' })
    .expand({ value: ['gamma', 'alpha', 'beta', 'delta'] });
  const dag = new DAG({ dagId: 'cursor_fields', tasks: [mapped, task('plain', () => 1)] });
  const get = async (query, status = 200) => {
    const response = await api.app.inject({ method: 'GET',
      url: '/api/v2/dags/cursor_fields/dagRuns/run/taskInstances?' + new URLSearchParams(query),
      headers: { authorization: 'Bearer test' } });
    assert.equal(response.statusCode, status, response.body);
    return response.json();
  };
  try {
    await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run', logicalDate: new Date('2026-01-01') });
    for (const field of ['id', 'state', 'duration', 'start_date', 'end_date', 'map_index', 'try_number',
      'logical_date', 'run_after', 'data_interval_start', 'data_interval_end', 'rendered_map_index', 'operator']) {
      const query = { cursor: '', order_by: '-' + field, limit: '2' };
      const expected = (await get({ ...query, limit: '100' })).task_instances.map((item) => item.id);
      const first = await get(query);
      const second = await get({ ...query, cursor: first.next_cursor });
      const third = await get({ ...query, cursor: second.next_cursor });
      assert.deepEqual([...first.task_instances, ...second.task_instances, ...third.task_instances].map((item) => item.id), expected, field);
      assert.equal(third.next_cursor, null);
      const back = await get({ ...query, cursor: second.previous_cursor });
      assert.deepEqual(back.task_instances.map((item) => item.id), first.task_instances.map((item) => item.id), field);
    }
    const token = (value) => Buffer.from(encode(value)).toString('base64url');
    await get({ cursor: 'A', order_by: 'duration' }, 400);
    await get({ cursor: '!', order_by: 'duration' }, 400);
    await get({ cursor: token([]), order_by: 'duration' }, 400);
    await get({ cursor: token([false, 'id']), order_by: 'duration' }, 400);
    await get({ cursor: token(['bad date', 'id']), order_by: 'start_date' }, 400);
    await get({ cursor: token([false, 'id']), order_by: 'state' }, 400);
    await get({ cursor: token('invalid'), order_by: 'duration' }, 400);
    await get({ cursor: token(['invalid', 'id']), order_by: 'duration' }, 400);
    await get({ cursor: token(['invalid', 'id']), order_by: 'start_date' }, 400);
    await get({ cursor: '', order_by: 'unknown' }, 400);
  } finally { await api.close(); await store.close(); }
});
