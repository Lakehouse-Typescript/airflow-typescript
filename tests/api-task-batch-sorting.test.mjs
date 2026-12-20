import assert from 'node:assert/strict';
import test from 'node:test';
import { AirflowApiServer, createSqliteMetadataStore, DAG, LocalExecutor, task } from '../dist/index.js';

test('batch task pages retain the best entries for every supported sort', { timeout: 60_000 }, async () => {
  const store = createSqliteMetadataStore(':memory:');
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
  const mapped = task('mapped', (_, { value }) => value).expand({ value: Array.from({ length: 15 }, (_, i) => i) });
  const dag = new DAG({ dagId: 'batch_sort', tasks: [mapped, task('plain', () => 1)] });
  const list = async (body) => {
    const response = await api.app.inject({ method: 'POST', url: '/api/v2/dags/~/dagRuns/~/taskInstances/list',
      headers: { authorization: 'Bearer test' }, payload: { dag_ids: ['batch_sort'], ...body } });
    assert.equal(response.statusCode, 200, response.body);
    return response.json();
  };
  try {
    await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    for (let index = 0; index < 15; index++) {
      const value = (index * 7) % 15;
      const date = new Date(Date.UTC(2026, 0, value + 1)).toISOString();
      await store.db.updateTable('task_instances').set({
        state: index % 4 === 0 ? 'none' : index % 3 === 0 ? 'skipped' : 'success',
        duration_ms: index % 5 === 0 ? null : value * 1000,
        start_date: index % 4 === 0 ? null : date,
        end_date: index % 4 === 0 ? null : date,
      }).where('dag_id', '=', 'batch_sort').where('run_id', '=', 'run')
        .where('task_id', '=', 'mapped').where('map_index', '=', index).execute();
    }
    const all = (await list({ page_limit: 100 })).task_instances;
    assert.equal(all.length, 16);
    const value = (item, field) => {
      if (field === 'state') return item.state === null || item.state === 'none' ? null : item.state;
      if (field === 'start_date' || field === 'end_date') return item[field] === null ? null : Date.parse(item[field]);
      return item[field];
    };
    for (const field of ['id', 'state', 'duration', 'start_date', 'end_date', 'map_index']) {
      for (const descending of [false, true]) {
        const expected = [...all].sort((a, b) => {
          const left = value(a, field), right = value(b, field);
          const compared = left === right ? 0 : left === null ? 1 : right === null ? -1
            : typeof left === 'number' && typeof right === 'number' ? left - right
            : String(left).localeCompare(String(right));
          return compared === 0 ? a.id.localeCompare(b.id) : descending ? -compared : compared;
        });
        for (const offset of [0, 3, 7, 13]) {
          const page = await list({ order_by: (descending ? '-' : '') + field, page_offset: offset, page_limit: 3 });
          assert.equal(page.total_entries, all.length);
          assert.deepEqual(page.task_instances.map((item) => item.id),
            expected.slice(offset, offset + 3).map((item) => item.id), field + ' ' + descending + ' ' + offset);
        }
      }
    }
  } finally { await api.close(); await store.close(); }
});
