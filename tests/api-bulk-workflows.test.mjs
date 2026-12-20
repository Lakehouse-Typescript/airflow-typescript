import assert from 'node:assert/strict';
import test from 'node:test';
import { AirflowApiServer, createSqliteMetadataStore, DAG, LocalExecutor, task } from '../dist/index.js';

test('bulk DAG and run changes respect missing and conflicting records', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
  const patch = async (path, actions) => {
    const response = await api.app.inject({ method: 'PATCH', url: '/api/v2/' + path,
      headers: { authorization: 'Bearer test' }, payload: { actions } });
    assert.equal(response.statusCode, 200, response.body);
    return response.json();
  };
  try {
    const dag = new DAG({ dagId: 'bulk', tasks: [task('one', () => 1), task('two', () => 2)] });
    const executor = new LocalExecutor({ metadataStore: store });
    for (const runId of ['first', 'second', 'running']) await executor.run(dag, { runId });
    await store.db.updateTable('dag_runs').set({ state: 'running', end_date: null })
      .where('dag_id', '=', 'bulk').where('run_id', '=', 'running').execute();

    let result = await patch('dags/bulk', [
      { action: 'create', entities: [{ dag_id: 'new' }] },
      { action: 'delete', entities: ['bulk'] },
      { action: 'update', entities: [{ dag_id: 'bulk', is_paused: true }], update_mask: ['unknown'] },
    ]);
    assert.equal(result.create.errors[0].status_code, 405);
    assert.equal(result.delete.errors[0].status_code, 405);
    assert.equal(result.update.errors[0].status_code, 400);
    result = await patch('dags/bulk', [{ action: 'update', entities: [
      { dag_id: 'bulk', scheduling_state: 'draining' }, { dag_id: 'missing', scheduling_state: 'active' },
    ], update_mask: ['scheduling_state'], action_on_non_existence: 'skip' }]);
    assert.deepEqual(result.update.success, ['bulk'], JSON.stringify(result));
    result = await patch('dags/bulk', [{ action: 'update', entities: [{ dag_id: 'missing', is_paused: true }] }]);
    assert.equal(result.update.errors[0].status_code, 404);

    result = await patch('dags/~/dagRuns', [
      { action: 'create', entities: [{ dag_run_id: 'new' }] },
      { action: 'update', entities: [{ dag_run_id: 'first' }] },
      { action: 'delete', entities: ['first'] },
    ]);
    assert.equal(result.create.errors[0].status_code, 405);
    assert.equal(result.update.errors[0].status_code, 400);
    assert.equal(result.delete.errors[0].status_code, 400);
    result = await patch('dags/bulk/dagRuns', [{ action: 'update', entities: [{ dag_run_id: 'missing' }] }]);
    assert.equal(result.update.errors[0].status_code, 404);
    result = await patch('dags/bulk/dagRuns', [{ action: 'update', action_on_non_existence: 'skip',
      entities: [{ dag_run_id: 'first', note: 'Reviewed' }, { dag_run_id: 'missing' }] }]);
    assert.deepEqual(result.update.success, ['bulk.first']);
    result = await patch('dags/bulk/dagRuns', [{ action: 'delete', entities: ['running', 'second'] }]);
    assert.deepEqual(result.delete.success, ['bulk.second']);
    assert.equal(result.delete.errors[0].status_code, 409);

    result = await patch('dags/bulk/dagRuns/first/taskInstances', [
      { action: 'create', entities: [{ task_id: 'new' }] },
      { action: 'update', entities: [{ task_id: 'missing' }], action_on_non_existence: 'skip' },
      { action: 'update', entities: [{ task_id: 'one', note: 'Reviewed' }] },
      { action: 'delete', entities: ['two', 'missing'], action_on_non_existence: 'skip' },
    ]);
    assert.equal(result.create.errors[0].status_code, 405);
    assert.equal(result.update.success.length, 1);
    assert.equal(result.delete.success.length, 1);
    result = await patch('dags/~/dagRuns/~/taskInstances', [
      { action: 'update', entities: [{ task_id: 'one' }] }, { action: 'delete', entities: ['one'] },
    ]);
    assert.equal(result.update.errors[0].status_code, 400);
    assert.equal(result.delete.errors[0].status_code, 400);
    result = await patch('dags/bulk/dagRuns/first/taskInstances', [
      { action: 'update', entities: [{ task_id: 'missing' }] },
      { action: 'delete', entities: ['missing'] },
    ]);
    assert.equal(result.update.errors[0].status_code, 404);
    assert.equal(result.delete.errors[0].status_code, 404);
  } finally { await api.close(); await store.close(); }
});
