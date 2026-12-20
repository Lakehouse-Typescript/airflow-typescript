import assert from 'node:assert/strict';
import test from 'node:test';
import { AirflowApiServer, createSqliteMetadataStore, CronPartitionTimetable, DAG, LocalExecutor, task } from '../dist/index.js';

test('DAG run mutations report concurrent changes and select partition date ranges', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
  const request = async (method, path, payload, expected = 200) => {
    const response = await api.app.inject({ method, url: '/api/v2/dags/' + path,
      headers: { authorization: 'Bearer test' }, payload });
    assert.equal(response.statusCode, expected, response.body);
    return response.json();
  };
  const clear = (body, expected) => request('POST', 'races/clearDagRuns', body, expected);
  const patch = (body, expected, query = '') => request('PATCH', 'races/dagRuns/one' + query, body, expected);
  const clearInstances = store.clearTaskInstances;
  const setState = store.setDagRunState;
  const updateNote = store.updateDagRunNote;
  const deleteRun = store.deleteDagRun;
  try {
    const dag = new DAG({ dagId: 'races', schedule: new CronPartitionTimetable('@daily'), tasks: [task('work', () => 1)] });
    const executor = new LocalExecutor({ metadataStore: store });
    for (const [runId, day] of [['one', 1], ['two', 2], ['three', null]]) {
      const date = day === null ? null : new Date(`2026-01-0${day}T00:00:00Z`);
      await executor.run(dag, { runId, logicalDate: date, partitionDate: date,
        partitionKey: day === null ? null : 'day_' + day });
    }
    const start = '2026-01-01T00:00:00Z';
    const end = '2026-01-02T00:00:00Z';
    assert.equal((await clear({ partition_date_start: start, partition_date_end: end })).total_entries, 2);
    assert.equal((await clear({ partition_date_start: end })).total_entries, 1);
    assert.equal((await clear({ partition_date_end: start })).total_entries, 1);
    await clear({ partition_date_start: end, partition_date_end: start }, 400);
    await request('POST', 'missing/clearDagRuns', { partition_key: 'day_1' }, 404);
    await request('PATCH', 'races/dagRuns/missing', { note: 'review' }, 404);
    await clear({ dag_runs: [{ dag_run_id: 'missing' }] }, 404);
    assert.equal((await patch({ state: 'failed' }, 200, '?update_mask=note')).state, 'success');
    assert.equal((await patch({ note: null })).note, null);

    for (const [state, status] of [['conflict', 409], ['not_found', 404]]) {
      store.setDagRunState = async () => state;
      await patch({ state: 'failed' }, status);
    }
    store.setDagRunState = setState;
    store.updateDagRunNote = async () => null;
    await patch({ note: 'changed' }, 404);
    store.updateDagRunNote = updateNote;

    for (const [state, status] of [['conflict', 409], ['not_found', 404], ['pending', 202]]) {
      store.clearTaskInstances = async () => ({ state, taskInstances: [] });
      await clear({ dag_runs: [{ dag_run_id: 'one' }], dry_run: false }, status);
    }
    store.setDagRunState = async (...args) => {
      const result = await setState.apply(store, args);
      await deleteRun.call(store, args[0], args[1]);
      return result;
    };
    await patch({ state: 'failed' }, 404);
  } finally {
    store.clearTaskInstances = clearInstances;
    store.setDagRunState = setState;
    store.updateDagRunNote = updateNote;
    store.deleteDagRun = deleteRun;
    await api.close();
    await store.close();
  }
});
