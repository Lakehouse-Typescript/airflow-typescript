import assert from 'node:assert/strict';
import test from 'node:test';
import { asset, AirflowApiServer, createSqliteMetadataStore, CronPartitionTimetable, DAG, LocalExecutor,
  PartitionedAssetTimetable, task } from '../dist/index.js';

test('partition date filters use local calendar boundaries across midnight changes', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
  const dags = [
    new DAG({ dagId: 'sao', schedule: new CronPartitionTimetable('@daily', { timezone: 'America/Sao_Paulo' }),
      tasks: [task('work', () => 1)] }),
    new DAG({ dagId: 'havana', schedule: new CronPartitionTimetable('@daily', { timezone: 'America/Havana' }),
      tasks: [task('work', () => 1)] }),
    new DAG({ dagId: 'plain', schedule: '@daily', tasks: [task('work', () => 1)] }),
    new DAG({ dagId: 'asset', schedule: new PartitionedAssetTimetable({ assets: asset('test://partition') }),
      tasks: [task('work', () => 1)] }),
  ];
  const list = async (dagId, query, status = 200) => {
    const response = await api.app.inject({ method: 'GET', url: `/api/v2/dags/${dagId}/dagRuns?` + new URLSearchParams(query),
      headers: { authorization: 'Bearer test' } });
    assert.equal(response.statusCode, status, response.body);
    return response.json();
  };
  try {
    const executor = new LocalExecutor({ metadataStore: store });
    for (const [index, times] of [
      [0, ['2018-11-04T02:59:59Z', '2018-11-04T03:00:00Z', '2018-11-05T01:59:59Z', '2018-11-05T02:00:00Z']],
      [1, ['2020-11-01T03:59:59Z', '2020-11-01T04:00:00Z', '2020-11-01T05:00:00Z', '2020-11-02T05:00:00Z']],
    ]) {
      for (const [number, instant] of times.entries()) {
        await executor.run(dags[index], { runId: 'run_' + number, logicalDate: null,
          partitionKey: 'key_' + number, partitionDate: new Date(instant) });
      }
    }
    await store.saveDagDefinition(dags[2].toDefinition());
    await store.saveDagDefinition(dags[3].toDefinition(), new Date(), undefined, undefined, dags[3].timetable);
    const sao = await list('sao', { partition_date_gte: '2018-11-04', partition_date_lte: '2018-11-04' });
    assert.deepEqual(sao.dag_runs.map((run) => run.dag_run_id).sort(), ['run_1', 'run_2']);
    const havana = await list('havana', { partition_date_gte: '2020-11-01', partition_date_lte: '2020-11-01' });
    assert.deepEqual(havana.dag_runs.map((run) => run.dag_run_id).sort(), ['run_1', 'run_2']);
    assert.equal((await list('asset', { partition_date_gte: '2026-01-01' })).total_entries, 0);
    await list('~', { partition_date_gte: '2026-01-01' }, 400);
    await list('plain', { partition_date_lte: '2026-01-01' }, 400);
    for (const value of ['invalid', '0000-01-01', '2026-00-01', '2026-13-01', '2026-01-00', '2018-02-30']) {
      await list('sao', { partition_date_gte: value }, 400);
    }
  } finally { await api.close(); await store.close(); }
});
