import assert from 'node:assert/strict';
import test from 'node:test';
import { AirflowApiServer, createSqliteMetadataStore, DAG, planBackfillRuns, task } from '../dist/index.js';

test('DAG scheduling updates report a definition deleted before readback', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
  const update = store.setDagSchedulingState.bind(store);
  try {
    const dag = new DAG({ dagId: 'deleted_dag', tasks: [task('work', () => 1)] });
    await store.saveDagDefinition(dag.toDefinition());
    store.setDagSchedulingState = async (...args) => {
      const updated = await update(...args);
      assert.equal(await store.deleteDagDefinition(dag.dagId), 'deleted');
      return updated;
    };
    const response = await api.app.inject({ method: 'PATCH', url: '/api/v2/dags/' + dag.dagId,
      headers: { authorization: 'Bearer test' }, payload: { is_paused: true } });
    assert.equal(response.statusCode, 404, response.body);
    assert.match(response.json().detail, /deleted_dag/);
    store.setDagSchedulingState = update;
    const missing = await api.app.inject({ method: 'PATCH', url: '/api/v2/dags/' + dag.dagId,
      headers: { authorization: 'Bearer test' }, payload: { is_paused: false } });
    assert.equal(missing.statusCode, 404, missing.body);
  } finally {
    store.setDagSchedulingState = update;
    await api.close();
    await store.close();
  }
});

for (const suffix of ['', '/dag_runs']) {
  test('backfill' + suffix + ' reports a DAG deleted after reading the backfill', async () => {
    const store = createSqliteMetadataStore(':memory:');
    const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
    const getBackfill = store.getBackfillRecord.bind(store);
    try {
      const date = new Date('2026-01-01T00:00:00Z');
      const dag = new DAG({ dagId: 'deleted_backfill_dag', schedule: '@daily', startDate: date,
        tasks: [task('work', () => 1)] });
      const definition = dag.toDefinition();
      await store.saveDagDefinition(definition);
      const runs = planBackfillRuns(definition, date, date, false, new Date('2026-01-03T00:00:00Z'));
      const backfill = await store.createBackfill({ dagId: dag.dagId, fromDate: date, toDate: date }, runs);
      store.getBackfillRecord = async (...args) => {
        const record = await getBackfill(...args);
        if (record !== null) assert.equal(await store.deleteDagDefinition(dag.dagId), 'deleted');
        return record;
      };
      const response = await api.app.inject({ method: 'GET', url: '/api/v2/backfills/' + backfill.id + suffix,
        headers: { authorization: 'Bearer test' } });
      assert.equal(response.statusCode, 404, response.body);
      assert.match(response.json().detail, /Backfill/);
    } finally {
      store.getBackfillRecord = getBackfill;
      await api.close();
      await store.close();
    }
  });
}
