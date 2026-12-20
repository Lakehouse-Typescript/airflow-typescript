import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import { Migrator } from 'kysely/migration';
import { AirflowApiServer, asset, createPostgresMetadataStore, createSqliteMetadataStore, DAG, LocalExecutor, task } from '../dist/index.js';
import { metadataMigrationProvider } from '../dist/storage/migrations.js';

test('SQLite upgrades existing asset events with an optional source task instance', async () => {
  const store = createSqliteMetadataStore(':memory:');
  try {
    const migrator = new Migrator({ db: store.db, provider: metadataMigrationProvider });
    const previous = await migrator.migrateTo('20261215_0064_triggerer_instance_references');
    assert.equal(previous.error, undefined);
    const now = '2026-01-01T00:00:00.000Z';
    await store.db.insertInto('assets').values({ uri: 'test://old', name: 'old',
      extra_json: '{"value":{}}', created_at: now, updated_at: now }).execute();
    await store.db.insertInto('asset_events').values({ event_id: 'old', asset_uri: 'test://old',
      timestamp: now, extra_json: '{"value":{}}' }).execute();
    const upgraded = await migrator.migrateToLatest();
    assert.equal(upgraded.error, undefined);
    await store.initialize();
    const row = await store.db.selectFrom('asset_events').select('source_task_instance_id').executeTakeFirstOrThrow();
    assert.equal(row.source_task_instance_id, null);
  } finally {
    await store.close();
  }
});

for (const dialect of ['sqlite', 'postgres']) {
  test(`${dialect} filters asset events by repeated extra values before pagination`, {
    skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL,
  }, async () => {
    const store = dialect === 'sqlite' ? createSqliteMetadataStore(':memory:')
      : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
    const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
    const source = asset('test://' + randomUUID());
    const other = asset('test://' + randomUUID());
    const values = [
      { region: 'us', env: 'prod', 'a.b"': 'x=y' },
      { region: 'us', env: 'dev' },
      { region: 'eu', env: 'prod' },
      { region: 'us', env: 'prod', count: 1 },
      { region: 'us', env: 'prod', count: '1' },
    ];
    try {
      const records = [];
      for (let i = 0; i < values.length; i++) {
        records.push(await store.createAssetEvent({
          asset: source, extra: values[i], timestamp: new Date(Date.UTC(2026, 0, i + 1)),
        }));
      }
      await store.createAssetEvent({ asset: other, extra: { region: 'us', env: 'prod' } });
      const request = (filters, options = {}) => {
        const query = new URLSearchParams({ asset_id: String(records[0].assetId), ...options });
        for (const filter of filters) query.append('extra', filter);
        return api.app.inject({ method: 'GET', url: '/api/v2/assets/events?' + query,
          headers: { authorization: 'Bearer test' } });
      };
      const response = await request(['region=us', 'env=prod'], { limit: '1', offset: '1' });
      assert.equal(response.statusCode, 200, response.body);
      assert.equal(response.json().total_entries, 3);
      assert.equal(response.json().asset_events[0].id, records[3].id);
      const special = await request(['a.b"=x=y']);
      assert.equal(special.statusCode, 200, special.body);
      assert.deepEqual(special.json().asset_events.map((event) => event.id), [records[0].id]);
      const typed = await request(['count=1']);
      assert.deepEqual(typed.json().asset_events.map((event) => event.id), [records[4].id]);
      const duplicate = await request(['region=eu', 'region=us', 'env=dev']);
      assert.deepEqual(duplicate.json().asset_events.map((event) => event.id), [records[1].id]);
      assert.equal((await request(['invalid'])).statusCode, 422);
      const empty = await request(['region=us', "x' OR 1=1 --=value"]);
      assert.equal(empty.json().total_entries, 0);
      assert.equal((await store.listAssetEventRecords(records[0].assetId, { extra: { region: 'eu' } })).totalEntries, 1);
    } finally {
      await api.close();
      await store.close();
    }
  });

  test(`${dialect} filters and orders asset events before pagination`, {
    skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL,
  }, async () => {
    const store = dialect === 'sqlite' ? createSqliteMetadataStore(':memory:')
      : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
    const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
    const source = asset('test://' + randomUUID());
    const records = [];
    try {
      for (let i = 0; i < 4; i++) {
        records.push(await store.createAssetEvent({
          asset: source, timestamp: new Date(Date.UTC(2026, 0, i + 1)),
          ...(i === 3 ? {} : {
            sourceDagId: i === 2 ? 'other' : 'dag', sourceRunId: 'run',
            sourceTaskId: i === 1 ? 'second' : 'first', sourceMapIndex: i - 1,
            partitionKey: i === 2 ? 'b' : 'a',
          }),
        }));
      }
      const request = (filters) => {
        const query = new URLSearchParams({ asset_id: String(records[0].assetId), ...filters });
        return api.app.inject({ method: 'GET', url: '/api/v2/assets/events?' + query,
          headers: { authorization: 'Bearer test' } });
      };
      const ids = (response) => response.json().asset_events.map((event) => event.id);
      const filtered = await request({ source_dag_id: 'dag', source_run_id: 'run', partition_key: 'a',
        order_by: '-timestamp', limit: '1', offset: '1' });
      assert.equal(filtered.statusCode, 200, filtered.body);
      assert.equal(filtered.json().total_entries, 2);
      assert.deepEqual(ids(filtered), [records[0].id]);
      assert.deepEqual(ids(await request({ source_task_id: 'second', source_map_index: '0' })), [records[1].id]);
      assert.deepEqual(ids(await request({ timestamp_gte: '2026-01-02T01:00:00+01:00',
        timestamp_lt: '2026-01-03T00:00:00Z' })), [records[1].id]);
      assert.deepEqual(ids(await request({ timestamp_gt: '2026-01-01T00:00:00Z',
        timestamp_lte: '2026-01-03T00:00:00Z', order_by: '-timestamp' })), [records[2].id, records[1].id]);
      assert.deepEqual(ids(await request({ order_by: 'source_dag_id' })),
        [records[0].id, records[1].id, records[2].id, records[3].id]);
      assert.equal((await request({ order_by: 'constructor' })).statusCode, 400);
      assert.equal((await request({ timestamp_gte: 'invalid' })).statusCode, 400);
      assert.equal((await request({ source_map_index: 'invalid' })).statusCode, 400);
      await assert.rejects(store.listAssetEventRecords(records[0].assetId, { timestampGt: new Date(NaN) }));
    } finally {
      await api.close();
      await store.close();
    }
  });

  test(`${dialect} retains the emitting task instance on asset events`, {
    skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL,
  }, async () => {
    const store = dialect === 'sqlite' ? createSqliteMetadataStore(':memory:')
      : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
    const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
    const id = 'source_' + randomUUID();
    const output = asset('test://' + randomUUID());
    const dag = new DAG({ dagId: id, tasks: [task('publish', () => 'done', { outlets: [output] })] });
    try {
      const result = await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
      assert.equal(result.dagRun.state, 'success');
      const assetId = (await store.getAssetRecordByUri(output.uri)).assetId;
      const event = (await store.listAssetEventRecords(assetId)).items[0];
      assert.ok(event);
      const expected = await store.getTaskInstanceEventId({ dagId: id, runId: 'run', taskId: 'publish', mapIndex: -1 });
      assert.ok(expected);
      assert.equal(event.sourceTaskInstanceId, expected);
      const request = (value) => api.app.inject({ method: 'GET',
        url: `/api/v2/assets/events?asset_id=${assetId}&source_task_instance_id=${value}`,
        headers: { authorization: 'Bearer test' } });
      const matching = await request(expected.toUpperCase());
      assert.equal(matching.statusCode, 200, matching.body);
      assert.equal(matching.json().total_entries, 1);
      assert.equal(matching.json().asset_events[0].source_task_instance_id, expected);
      assert.equal((await request(randomUUID())).json().total_entries, 0);
      assert.equal((await request('invalid')).statusCode, 400);
      await assert.rejects(store.createAssetEvent({ asset: output, sourceTaskInstanceId: 'invalid' }));
    } finally {
      await api.close();
      try { await store.deleteDagDefinition(id); } finally { await store.close(); }
    }
  });

  test(`${dialect} searches asset event names with wildcard and prefix rules`, {
    skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL,
  }, async () => {
    const store = dialect === 'sqlite' ? createSqliteMetadataStore(':memory:')
      : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
    const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
    const token = randomUUID();
    try {
      const records = [];
      for (const name of ['Orders_', 'orders_', 'Archive_']) {
        records.push(await store.createAssetEvent({ asset: asset('test://' + randomUUID(), { name: name + token }) }));
      }
      const request = (filters) => api.app.inject({ method: 'GET',
        url: '/api/v2/assets/events?' + new URLSearchParams(filters), headers: { authorization: 'Bearer test' } });
      const ids = (response) => response.json().asset_events.map((event) => event.id);
      const wildcard = await request({ name_pattern: 'ord_rs%' + token });
      assert.equal(wildcard.statusCode, 200, wildcard.body);
      assert.deepEqual(ids(wildcard), [records[0].id, records[1].id]);
      const prefix = await request({ name_pattern: token, name_prefix_pattern: 'Orders_' });
      assert.deepEqual(ids(prefix), [records[0].id]);
      const alternatives = await request({ name_pattern: 'Orders%'+ token + '|Archive%' + token, limit: '1', offset: '2' });
      assert.equal(alternatives.json().total_entries, 3);
      assert.deepEqual(ids(alternatives), [records[2].id]);
      const injection = await request({ name_pattern: "' OR 1=1 --" + token });
      assert.equal(injection.json().total_entries, 0);
    } finally {
      await api.close();
      await store.close();
    }
  });

  test(`${dialect} bounds opt-in partition key regular expressions`, {
    skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL,
  }, async () => {
    const store = dialect === 'sqlite' ? createSqliteMetadataStore(':memory:')
      : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
    const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false, regexpQueryTimeoutMs: 5000 });
    const disabled = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false, regexpQueryTimeoutMs: 0 });
    const source = asset('test://' + randomUUID());
    try {
      const records = [];
      for (const key of ['2026-01', '2026-02', 'other', null]) {
        records.push(await store.createAssetEvent({ asset: source, partitionKey: key }));
      }
      const request = (server, pattern, options = {}) => server.app.inject({ method: 'GET',
        url: '/api/v2/assets/events?' + new URLSearchParams({ asset_id: String(records[0].assetId),
          partition_key_regexp_pattern: pattern, ...options }), headers: { authorization: 'Bearer test' } });
      assert.equal((await request(disabled, '^2026')).statusCode, 400);
      const result = await request(api, '^2026-', { order_by: '-timestamp', limit: '1', offset: '1' });
      assert.equal(result.statusCode, 200, result.body);
      assert.equal(result.json().total_entries, 2);
      assert.equal(result.json().asset_events[0].id, records[0].id);
      assert.equal((await request(api, '[')).statusCode, 400);
      if (dialect === 'sqlite') {
        await store.createAssetEvent({ asset: source, partitionKey: 'a'.repeat(249) + '!' });
        const timed = await store.listAssetEventRecords(records[0].assetId, {
          partitionKeyRegexpPattern: '^(a+)+$', regexpQueryTimeoutMs: 500,
        }).then(() => null, (error) => error);
        assert.ok(timed instanceof RangeError);
        assert.match(timed.message, /timeout/);
      }
    } finally {
      await api.close();
      await disabled.close();
      await store.close();
    }
  });
}
