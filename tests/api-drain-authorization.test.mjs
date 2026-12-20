import assert from 'node:assert/strict';
import test from 'node:test';
import { AirflowApiServer, asset, createSqliteMetadataStore, DAG, task } from '../dist/index.js';

test('draining requires DAG edit permission for runs, backfills and materializations', async () => {
  const store = createSqliteMetadataStore(':memory:');
  let allowDrain = false;
  const checks = [];
  const api = new AirflowApiServer({ metadataStore: store, logger: false, authManager: {
    authenticate: () => ({ username: 'operator' }),
    authorizeRequest: (_, request) => {
      if (request.body?.scheduling_state !== 'draining') return true;
      checks.push([request.method, request.params.dag_id]);
      return allowDrain;
    },
  } });
  const output = asset('test://drain-output');
  const dags = [
    new DAG({ dagId: 'manual', isPausedUponCreation: false, tasks: [task('work', () => 1)] }),
    new DAG({ dagId: 'backfill', schedule: '@daily', startDate: new Date('2026-01-01T00:00:00Z'),
      isPausedUponCreation: false, tasks: [task('work', () => 1)] }),
    new DAG({ dagId: 'producer', isPausedUponCreation: false, tasks: [task('work', () => 1, { outlets: [output] })] }),
  ];
  const post = async (path, payload, status) => {
    const response = await api.app.inject({ method: 'POST', url: '/api/v2/' + path, payload });
    assert.equal(response.statusCode, status, path + ': ' + response.body);
    return response.json();
  };
  try {
    for (const dag of dags) await store.saveDagDefinition(dag.toDefinition());
    const assetId = (await store.getAssetRecordByUri(output.uri)).assetId;
    const requests = [
      ['dags/manual/dagRuns', { dag_run_id: 'run', logical_date: null, drain_dag: true }],
      ['backfills', { dag_id: 'backfill', from_date: '2026-01-01T00:00:00Z',
        to_date: '2026-01-01T00:00:00Z', drain_dag: true }],
      [`assets/${assetId}/materialize`, { dag_run_id: 'materialized', logical_date: null, drain_dag: true }],
    ];
    for (const [path, payload] of requests) assert.match((await post(path, payload, 403)).detail, /permission/i);
    assert.deepEqual(checks, [['PATCH', 'manual'], ['PATCH', 'backfill'], ['PATCH', 'producer']]);
    for (const dag of dags) assert.equal((await store.getDagDefinitionRecord(dag.dagId)).schedulingState, 'active');
    allowDrain = true;
    for (const [path, payload] of requests) await post(path, payload, 200);
    for (const dag of dags) assert.equal((await store.getDagDefinitionRecord(dag.dagId)).schedulingState, 'draining');
  } finally { await api.close(); await store.close(); }
});
