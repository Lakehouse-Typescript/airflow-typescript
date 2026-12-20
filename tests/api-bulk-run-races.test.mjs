import assert from 'node:assert/strict';
import test from 'node:test';
import { AirflowApiServer, createSqliteMetadataStore, DAG, LocalExecutor, task } from '../dist/index.js';

test('bulk DAG run changes report records that change after selection', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
  const patch = async (dagId, actions) => {
    const response = await api.app.inject({ method: 'PATCH', url: `/api/v2/dags/${dagId}/dagRuns`,
      headers: { authorization: 'Bearer test' }, payload: { actions } });
    assert.equal(response.statusCode, 200, response.body);
    return response.json();
  };
  const updateNote = store.updateDagRunNote;
  const setState = store.setDagRunState;
  const deleteRun = store.deleteDagRun;
  try {
    const dag = new DAG({ dagId: 'races', tasks: [task('work', () => 1)] });
    const executor = new LocalExecutor({ metadataStore: store });
    for (const runId of ['a', 'b', 'c', 'd']) await executor.run(dag, { runId });

    let result = await patch('races', [
      { action: 'update', entities: [{ dag_run_id: 'z' }, { dag_run_id: 'y' }] },
      { action: 'delete', entities: ['z', 'y'] },
    ]);
    assert.match(result.update.errors[0].error, /\[\["races","y"\],\["races","z"\]\]/);
    assert.equal(result.delete.errors[0].status_code, 404);

    store.updateDagRunNote = async (dagId, runId, note) => {
      await deleteRun.call(store, dagId, runId);
      return updateNote.call(store, dagId, runId, note);
    };
    result = await patch('races', [{ action: 'update', entities: [{ dag_run_id: 'a', note: 'review' }] }]);
    assert.equal(result.update.errors[0].status_code, 404);
    store.updateDagRunNote = updateNote;

    for (const [runId, outcome, status] of [['b', 'not_found', 404], ['c', 'conflict', 409]]) {
      store.setDagRunState = async () => outcome;
      result = await patch('races', [{ action: 'update', entities: [{ dag_run_id: runId, state: 'failed' }] }]);
      assert.equal(result.update.errors[0].status_code, status);
      assert.deepEqual(result.update.success, []);
    }
    store.setDagRunState = setState;

    store.deleteDagRun = async (dagId, runId) => {
      if (runId === 'b') {
        await store.db.updateTable('dag_runs').set({ state: 'running', end_date: null })
          .where('dag_id', '=', dagId).where('run_id', '=', runId).execute();
      } else if (runId === 'c' || runId === 'd') {
        await deleteRun.call(store, dagId, runId);
      }
      return deleteRun.call(store, dagId, runId);
    };
    result = await patch('races', [{ action: 'delete', entities: ['b', 'c'] }]);
    assert.deepEqual(result.delete.errors.map((error) => error.status_code), [409, 404]);
    result = await patch('races', [{ action: 'delete', action_on_non_existence: 'skip', entities: ['d'] }]);
    assert.deepEqual(result.delete.errors, []);
    assert.deepEqual(result.delete.success, []);

    result = await patch('~', [
      { action: 'update', entities: [{ dag_run_id: 'missing' }] },
      { action: 'delete', entities: [{ dag_run_id: 'missing' }] },
    ]);
    assert.equal(result.update.errors[0].status_code, 400);
    assert.equal(result.delete.errors[0].status_code, 400);
  } finally {
    store.updateDagRunNote = updateNote;
    store.setDagRunState = setState;
    store.deleteDagRun = deleteRun;
    await api.close();
    await store.close();
  }
});
