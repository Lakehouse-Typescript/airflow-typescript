import assert from 'node:assert/strict';
import test from 'node:test';
import { AirflowApiServer, createSqliteMetadataStore, DAG, LocalExecutor, task } from '../dist/index.js';

test('DAG changes report invalid scheduling states and protect running tasks from deletion', { timeout: 30_000 }, async () => {
  const store = createSqliteMetadataStore(':memory:');
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
  let started, release;
  const ready = new Promise((resolve) => { started = resolve; });
  const gate = new Promise((resolve) => { release = resolve; });
  const dag = new DAG({ dagId: 'active', tasks: [task('work', async () => { started(); await gate; return 1; })] });
  const request = async (method, path, status, payload) => {
    const response = await api.app.inject({ method, url: '/api/v2/' + path,
      headers: { authorization: 'Bearer test' }, ...(payload === undefined ? {} : { payload }) });
    assert.equal(response.statusCode, status, response.body);
    return response.body ? response.json() : null;
  };
  const running = new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
  try {
    await ready;
    assert.match((await request('DELETE', 'dags/active', 409)).detail, /still running/);
    await request('PATCH', 'dags/active', 422, { is_paused: true, scheduling_state: 'paused' });
    await request('PATCH', 'dags/active?update_mask=unknown', 400, { is_paused: true });
    await request('PATCH', 'dags/active?update_mask=scheduling_state', 422, { is_paused: true });
    const bulk = await request('PATCH', 'dags/bulk', 200, { actions: [
      { action: 'update', entities: [{ dag_id: 'active', is_paused: true, scheduling_state: 'paused' }] },
    ] });
    assert.equal(bulk.update.errors[0].status_code, 422);
    release();
    assert.equal((await running).dagRun.state, 'success');
    await request('DELETE', 'dags/active', 204);
    await request('DELETE', 'dags/active', 404);
  } finally {
    release();
    await running.catch(() => {});
    await api.close();
    await store.close();
  }
});

test('DAG scheduling updates report deletion before the response is read', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
  const update = store.setDagSchedulingState.bind(store);
  const dag = new DAG({ dagId: 'deleted_during_update', isPausedUponCreation: false, tasks: [task('work', () => 1)] });
  try {
    await store.saveDagDefinition(dag.toDefinition());
    store.setDagSchedulingState = async (...args) => {
      const updated = await update(...args);
      assert.equal(await store.deleteDagDefinition(dag.dagId), 'deleted');
      return updated;
    };
    const response = await api.app.inject({ method: 'PATCH', url: '/api/v2/dags/' + dag.dagId,
      headers: { authorization: 'Bearer test' }, payload: { is_paused: true } });
    assert.equal(response.statusCode, 404, response.body);
    assert.match(response.json().detail, /not found/);
  } finally { await api.close(); await store.close(); }
});
