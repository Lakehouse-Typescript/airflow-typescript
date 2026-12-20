import assert from 'node:assert/strict';
import test from 'node:test';
import { AirflowApiServer, createSqliteMetadataStore, DAG, task } from '../dist/index.js';

test('team access applies to bundles, backfills and bulk DAG changes', async () => {
  const previous = process.env.AIRFLOW__CORE__MULTI_TEAM;
  process.env.AIRFLOW__CORE__MULTI_TEAM = 'true';
  const store = createSqliteMetadataStore(':memory:');
  const signingKey = 'team-access-signing-key-for-tests-12345';
  const admin = new AirflowApiServer({ metadataStore: store, apiToken: 'admin', executionApiSigningKey: signingKey, logger: false });
  const checks = [];
  const scoped = new AirflowApiServer({ metadataStore: store, executionApiSigningKey: signingKey, logger: false, authManager: {
    authenticate: () => ({ username: 'reader', displayName: 'Reader' }),
    authorizeRequest: () => true,
    authorizeTeam: (_, context) => {
      checks.push([context.resource, context.action, context.teamName]);
      return context.teamName === 'analytics';
    },
  } });
  const request = async (api, method, path, payload, status = 200) => {
    const response = await api.app.inject({ method, url: '/api/v2/' + path,
      headers: { authorization: 'Bearer admin' }, ...(payload === undefined ? {} : { payload }) });
    assert.equal(response.statusCode, status, method + ' ' + path + ': ' + response.body);
    return response.body ? response.json() : null;
  };
  try {
    await store.syncTeams(['analytics', 'finance']);
    for (const team of ['analytics', 'finance']) {
      const bundle = { bundleName: 'bundle_' + team, bundleVersion: 'a'.repeat(64), archive: 'archive', teamName: team };
      const dag = new DAG({ dagId: 'dag_' + team, schedule: '@daily', isPausedUponCreation: false,
        startDate: new Date('2025-01-01T00:00:00Z'), tasks: [task('work', () => 1)] });
      await store.saveDagDefinition(dag.toDefinition(), new Date(),
        { root: '/virtual/' + team, file: '/virtual/' + team + '/dag.mjs',
          bundleName: bundle.bundleName, bundleVersion: bundle.bundleVersion }, bundle);
      await store.saveDagImportErrors(bundle.bundleName, bundle.bundleVersion,
        [{ relativeFileloc: 'broken.mjs', message: 'Missing setting', stack: null }]);
    }

    const bundles = await request(scoped, 'GET', 'dagBundles');
    assert.deepEqual(bundles.dag_bundles.map((bundle) => bundle.name), ['bundle_analytics']);
    await request(scoped, 'GET', 'dagBundles/bundle_analytics');
    await request(scoped, 'GET', 'dagBundles/bundle_finance/files', undefined, 403);
    const errors = await request(scoped, 'GET', 'importErrors');
    assert.equal(errors.total_entries, 1);
    const allErrors = await request(admin, 'GET', 'importErrors');
    const financeError = allErrors.import_errors.find((error) => error.bundle_name === 'bundle_finance');
    await request(scoped, 'GET', 'importErrors/' + financeError.import_error_id, undefined, 403);
    await request(scoped, 'PUT', 'parseDagFile/' + financeError.file_token, undefined, 403);

    const range = { from_date: '2026-01-02T00:00:00Z', to_date: '2026-01-03T00:00:00Z' };
    const allowed = await request(scoped, 'POST', 'backfills', { ...range, dag_id: 'dag_analytics' });
    const denied = await request(admin, 'POST', 'backfills', { ...range, dag_id: 'dag_finance' });
    await request(scoped, 'POST', 'backfills/dry_run', { ...range, dag_id: 'dag_finance' }, 403);
    await request(scoped, 'GET', 'backfills?dag_id=dag_finance', undefined, 403);
    await request(scoped, 'GET', 'backfills/' + allowed.id);
    await request(scoped, 'GET', 'backfills/' + denied.id + '/dag_runs', undefined, 403);
    await request(scoped, 'PUT', 'backfills/' + denied.id + '/pause', undefined, 403);
    assert.equal((await request(scoped, 'PUT', 'backfills/' + allowed.id + '/pause')).is_paused, true);

    const update = (entities) => ({ actions: [{ action: 'update', entities }] });
    await request(scoped, 'PATCH', 'dags/bulk', update([
      { dag_id: 'dag_analytics', is_paused: true }, { dag_id: 'dag_finance', is_paused: true },
    ]), 403);
    await request(scoped, 'PATCH', 'dags/~/dagRuns', {
      actions: [{ action: 'update', entities: [{ dag_run_id: 'unknown' }] }],
    }, 403);
    await request(scoped, 'PATCH', 'dags/~/dagRuns', {
      actions: [{ action: 'update', entities: [{ dag_id: 'dag_finance', dag_run_id: 'unknown' }] }],
    }, 403);
    const updated = await request(scoped, 'PATCH', 'dags/bulk',
      update([{ dag_id: 'dag_analytics', is_paused: true }]));
    assert.deepEqual(updated.update.success, ['dag_analytics']);
    assert.ok(checks.some(([resource, action, team]) =>
      resource === 'dag' && action === 'update' && team === 'finance'));
    assert.equal((await store.getDagDefinitionRecord('dag_finance')).schedulingState, 'active');
    assert.equal((await store.getDagDefinitionRecord('dag_analytics')).schedulingState, 'paused');
  } finally {
    await scoped.close(); await admin.close(); await store.close();
    if (previous === undefined) delete process.env.AIRFLOW__CORE__MULTI_TEAM;
    else process.env.AIRFLOW__CORE__MULTI_TEAM = previous;
  }
});
