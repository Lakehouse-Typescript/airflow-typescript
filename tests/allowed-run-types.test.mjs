import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import {
  AirflowApiServer, Asset, AssetOrTimeSchedule, createPostgresMetadataStore, createSqliteMetadataStore,
  CronTriggerTimetable, DAG, LocalExecutor, PartitionedAssetTimetable, planBackfillRuns, SchedulerService, task,
} from '../dist/index.js';

test('run type declarations accept a single type and treat an empty list as unrestricted', async () => {
  const make = (allowedRunTypes) => new DAG({
    dagId: 'run_types', allowedRunTypes, tasks: [task('work', () => 1)],
  });
  assert.deepEqual(make('manual').allowedRunTypes, ['manual']);
  assert.equal(make([]).allowedRunTypes, null);
  assert.throws(() => make(['unknown']), /supported DAG run types/);
  await assert.rejects(new LocalExecutor().run(make('scheduled')), /does not allow manual/);
  assert.equal((await new LocalExecutor().run(make([]))).dagRun.state, 'success');
});

for (const dialect of ['sqlite', 'postgres']) {
  test(`${dialect} applies run type restrictions to API and automatic runs`, {
    skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL, timeout: 30_000,
  }, async () => {
    const store = dialect === 'sqlite' ? createSqliteMetadataStore(':memory:')
      : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
    const ids = ['time', 'asset', 'all'].map((name) => name + '_' + randomUUID());
    const assets = ids.map((id) => new Asset('test://' + id));
    const dags = ids.map((dagId, index) => new DAG({
      dagId, isPausedUponCreation: false, startDate: new Date('2026-01-01T00:00:00Z'),
      allowedRunTypes: index === 0 ? 'scheduled' : index === 1 ? 'asset_triggered' : [],
      schedule: new AssetOrTimeSchedule({ timetable: new CronTriggerTimetable('@daily'), assets: assets[index] }),
      tasks: [task('work', () => 'done', { outlets: [assets[index]] })],
    }));
    const errors = [];
    const scheduler = new SchedulerService({ dags, metadataStore: store, onError: (error) => errors.push(error) });
    const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
    const post = (url, payload) => api.app.inject({
      method: 'POST', url, headers: { authorization: 'Bearer test' }, payload,
    });
    try {
      await scheduler.runOnce();
      for (const asset of assets) await store.createAssetEvent({ asset });
      await scheduler.runOnce();
      assert.deepEqual(errors, []);
      for (const index of [0, 1]) {
        const manual = await post(`/api/v2/dags/${ids[index]}/dagRuns`, { logical_date: null });
        assert.equal(manual.statusCode, 400, manual.body);
        assert.match(manual.json().detail, /does not allow manual/);
        for (const suffix of ['/dry_run', '']) {
          const response = await post('/api/v2/backfills' + suffix, {
            dag_id: ids[index], from_date: '2026-01-01T00:00:00Z', to_date: '2026-01-02T00:00:00Z',
          });
          assert.equal(response.statusCode, 400, response.body);
          assert.match(response.json().detail, /does not allow backfill/);
        }
        const assetId = (await store.getAssetRecordByUri(assets[index].uri))?.assetId;
        assert.ok(assetId);
        const materialize = await post(`/api/v2/assets/${assetId}/materialize`, {});
        assert.equal(materialize.statusCode, 400, materialize.body);
      }
      const manual = await post(`/api/v2/dags/${ids[2]}/dagRuns`, { logical_date: null, dag_run_id: 'manual' });
      assert.equal(manual.statusCode, 200, manual.body);
      const backfills = planBackfillRuns(dags[2].toDefinition(),
        new Date('2026-01-01T00:00:00Z'), new Date('2026-01-02T00:00:00Z'));
      assert.ok(backfills.length > 0);
      await assert.rejects(store.createBackfill({ dagId: ids[0], fromDate: new Date('2026-01-01T00:00:00Z'),
        toDate: new Date('2026-01-02T00:00:00Z') }, backfills), /does not allow backfill/);
      await scheduler.stop();
      const types = await Promise.all(ids.map(async (id) =>
        [...new Set((await store.listDagRuns(id)).map((run) => run.runType))].sort()));
      assert.deepEqual(types[0], ['scheduled']);
      assert.deepEqual(types[1], ['asset_triggered']);
      assert.deepEqual(types[2], ['asset_triggered', 'manual', 'scheduled']);
      const assetId = (await store.getAssetRecordByUri(assets[2].uri)).assetId;
      const materialize = await post(`/api/v2/assets/${assetId}/materialize`, { dag_run_id: 'materialize' });
      assert.equal(materialize.statusCode, 200, materialize.body);
      const backfill = await post('/api/v2/backfills', {
        dag_id: ids[2], from_date: '2026-01-01T00:00:00Z', to_date: '2026-01-02T00:00:00Z',
      });
      assert.equal(backfill.statusCode, 200, backfill.body);
    } finally {
      await scheduler.stop();
      await api.close();
      try { for (const id of ids) await store.deleteDagDefinition(id); } finally { await store.close(); }
    }
  });

  test(`${dialect} applies run type restrictions to partitioned asset schedules`, {
    skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL, timeout: 30_000,
  }, async () => {
    const store = dialect === 'sqlite' ? createSqliteMetadataStore(':memory:')
      : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
    const ids = ['blocked', 'allowed'].map((name) => name + '_' + randomUUID());
    const assets = ids.map((id) => new Asset('test://' + id));
    const dags = ids.map((dagId, index) => new DAG({
      dagId, isPausedUponCreation: false, allowedRunTypes: index === 0 ? 'manual' : 'asset_triggered',
      schedule: new PartitionedAssetTimetable({ assets: assets[index] }), tasks: [task('work', () => 'done')],
    }));
    const errors = [];
    const scheduler = new SchedulerService({ dags, metadataStore: store, onError: (error) => errors.push(error) });
    try {
      await scheduler.runOnce();
      for (const asset of assets) await store.createAssetEvent({ asset, partitionKey: 'partition' });
      await scheduler.runOnce();
      await scheduler.stop();
      assert.deepEqual(errors, []);
      assert.deepEqual(await store.listDagRuns(ids[0]), []);
      assert.deepEqual((await store.listDagRuns(ids[1])).map((run) => run.runType), ['asset_triggered']);
    } finally {
      await scheduler.stop();
      try { for (const id of ids) await store.deleteDagDefinition(id); } finally { await store.close(); }
    }
  });

  test(`${dialect} checks the pinned version and current scheduling policy atomically`, {
    skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL, timeout: 30_000,
  }, async () => {
    const store = dialect === 'sqlite' ? createSqliteMetadataStore(':memory:')
      : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
    const dagId = 'version_policy_' + randomUUID();
    const make = (allowedRunTypes) => new DAG({
      dagId, allowedRunTypes, isPausedUponCreation: false, tasks: [task('work', () => 1)],
    });
    const timestamp = new Date();
    const run = (runId, runType, createdDagVersionId) => ({
      dagId, runId, runType, createdDagVersionId, state: 'queued', queuedAt: timestamp,
      logicalDate: null, partitionKey: null, partitionDate: null, dataIntervalStart: null,
      dataIntervalEnd: null, runAfter: timestamp, startDate: null, endDate: null,
    });
    const event = (runId) => ({ type: 'dag_run_state', dagId, runId, state: 'queued', timestamp });
    try {
      await store.saveDagDefinition(make('asset_materialization').toDefinition());
      const first = await store.getDagVersion(dagId, 1);
      assert.ok(first);
      await store.saveDagDefinition(make('manual').toDefinition());
      await assert.rejects(store.tryCreateDagRun(run('blocked', 'asset_materialization'), event('blocked'), {}),
        /does not allow asset_materialization/);
      assert.equal(await store.tryCreateDagRun(run('pinned', 'asset_materialization', first.id), event('pinned'), {}), true);
      assert.equal((await store.getDagRun(dagId, 'pinned')).createdDagVersionId, first.id);
      assert.equal(await store.tryCreateScheduledDagRun(run('scheduled', 'scheduled'), event('scheduled'), {}, 10), false);
    } finally {
      try { await store.deleteDagDefinition(dagId); } finally { await store.close(); }
    }
  });
}
