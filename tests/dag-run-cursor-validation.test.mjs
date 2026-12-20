import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import { decode, encode } from '@msgpack/msgpack';
import { createPostgresMetadataStore, createSqliteMetadataStore, DAG, LocalExecutor, task } from '../dist/index.js';

const token = (value) => Buffer.from(encode(value)).toString('base64url');

for (const dialect of ['sqlite', 'postgres']) {
  test(`${dialect} validates cursor values and pages extended DAG run orders`, {
    skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL,
  }, async () => {
    const store = dialect === 'sqlite' ? createSqliteMetadataStore(':memory:')
      : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
    const dagId = 'cursor_values_' + randomUUID();
    const query = (orderBy, cursor) => store.listDagRunBatchRecords({ dagIds: [dagId], orderBy: [orderBy],
      orderByType: 'get', pageLimit: 1, cursor });
    try {
      const dag = new DAG({ dagId, tasks: [task('work', () => 1)] });
      const executor = new LocalExecutor({ metadataStore: store });
      for (let day = 1; day <= 3; day += 1) {
        const date = new Date(`2026-01-0${day}T00:00:00Z`);
        await executor.run(dag, { runId: `run_${day}`, logicalDate: date, runAfter: date, params: { day } });
      }
      for (const order of [
        'id', 'logical_date', '-run_after', 'duration', 'conf', 'run_id', 'state', 'dag_id',
        'run_after', '-start_date', 'end_date', 'updated_at', 'partition_date', 'dag_run_id',
      ]) {
        const first = await query(order, '');
        const second = await query(order, first.nextCursor);
        const back = await query(order, second.previousCursor);
        assert.equal(first.items.length, 1);
        assert.notEqual(first.items[0].dagRun.runId, second.items[0].dagRun.runId, order);
        assert.equal(back.items[0].dagRun.runId, first.items[0].dagRun.runId);
        if (order === 'conf') {
          const [stored, id] = decode(Buffer.from(first.nextCursor, 'base64url'));
          const legacy = token([JSON.parse(stored).value, id]);
          assert.equal((await query(order, legacy)).items[0].dagRun.runId, second.items[0].dagRun.runId);
        }
      }
      for (const [order, cursor, error] of [
        ['id', '!', /Invalid cursor/], ['id', 'AA', /structure/], ['id', '_w', /Invalid cursor/],
        ['id', token([]), /query shape/], ['id', token([false]), /Invalid cursor/],
        ['logical_date', token(['invalid', 1]), /Invalid cursor/],
        ['duration', token([false, 1]), /Invalid cursor/], ['conf', token([42, 1]), /Invalid cursor/],
        ['run_id', token([false, 1]), /Invalid cursor/],
      ]) await assert.rejects(query(order, cursor), error);

      for (const [order, value] of [
        ['logical_date', '2026-01-02T00:00:00Z'], ['duration', 0], ['conf', { day: 2 }], ['conf', '{}'],
      ]) assert.equal((await query(order, token([value, 1]))).items.length <= 1, true);
    } finally {
      try { await store.deleteDagDefinition(dagId); } finally { await store.close(); }
    }
  });
}
