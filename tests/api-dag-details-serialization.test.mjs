import assert from 'node:assert/strict';
import test from 'node:test';
import { AirflowApiServer, asset, assetAlias, createSqliteMetadataStore, CronPartitionTimetable, DAG, LocalExecutor,
  PartitionedAssetTimetable, task } from '../dist/index.js';
import { componentJobId } from '../dist/component-jobs.js';

test('DAG details serialize asset expressions and timeout durations', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
  const orders = asset('test://orders', { name: 'Orders' });
  const updates = assetAlias('updates');
  const cases = [
    ['direct', orders, 90_061_250, 'P1DT1H1M1.25S'],
    ['alias', updates, 60_000, 'PT1M'],
    ['both', orders.and(updates), 86_400_000, 'P1D'],
    ['either', orders.or(updates), 0, 'PT0S'],
  ];
  try {
    for (const [id, schedule, timeout, duration] of cases) {
      const dag = new DAG({ dagId: id, schedule, dagRunTimeoutMs: timeout, tasks: [task('work', () => 1)] });
      await store.saveDagDefinition(dag.toDefinition(), new Date(), undefined, undefined, dag.timetable);
      const response = await api.app.inject({ method: 'GET', url: '/api/v2/dags/' + id + '/details',
        headers: { authorization: 'Bearer test' } });
      assert.equal(response.statusCode, 200, response.body);
      const details = response.json();
      assert.equal(details.dag_run_timeout, duration);
      const direct = { asset: { uri: orders.uri, name: 'Orders', group: 'asset' } };
      const alias = { alias: { name: 'updates', group: 'asset' } };
      const expected = id === 'direct' ? direct : id === 'alias' ? alias
        : { [id === 'both' ? 'and' : 'or']: [direct, alias] };
      assert.deepEqual(details.asset_expression, expected);
    }
  } finally { await api.close(); await store.close(); }
});

test('task details show the triggerer when a deferred trigger is claimed', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
  const dag = new DAG({ dagId: 'deferred', tasks: [
    task('wait', (context) => context.defer({ type: 'example.wait', args: { private: 'value' } })),
  ] });
  const get = async () => {
    const response = await api.app.inject({ method: 'GET',
      url: '/api/v2/dags/deferred/dagRuns/run/taskInstances/wait/-1', headers: { authorization: 'Bearer test' } });
    assert.equal(response.statusCode, 200, response.body);
    return response.json();
  };
  try {
    await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    const initial = await get();
    assert.equal(initial.trigger.classpath, 'example.wait');
    assert.equal(initial.trigger.kwargs, '{}');
    assert.equal(initial.trigger.triggerer_id, null);
    const [trigger] = await store.listTaskTriggersForExecution();
    await store.claimTaskTriggerForExecution(trigger.triggerId, 'lease', new Date(), new Date(Date.now() + 60_000), 'triggerer');
    assert.equal((await get()).trigger.triggerer_id, componentJobId('triggerer'));
  } finally { await api.close(); await store.close(); }
});

test('legacy DAG metadata reports partitioned timetables', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
  const schedules = [
    ['cron', new CronPartitionTimetable('@daily'), true],
    ['asset', new PartitionedAssetTimetable({ assets: asset('test://partition') }), true],
    ['plain', '@daily', false],
  ];
  try {
    for (const [id, schedule, expected] of schedules) {
      const dag = new DAG({ dagId: 'legacy_' + id, schedule, tasks: [task('work', () => 1)] });
      const definition = { ...dag.toDefinition() };
      delete definition.timetablePartitioned;
      await store.saveDagDefinition(definition);
      const response = await api.app.inject({ method: 'GET', url: '/api/v2/dags/' + dag.dagId,
        headers: { authorization: 'Bearer test' } });
      assert.equal(response.statusCode, 200, response.body);
      assert.equal(response.json().timetable_partitioned, expected, id);
    }
  } finally { await api.close(); await store.close(); }
});
