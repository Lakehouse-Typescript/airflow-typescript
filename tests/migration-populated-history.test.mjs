import assert from 'node:assert/strict';
import test from 'node:test';
import { Migrator } from 'kysely/migration';
import { asset, createSqliteMetadataStore, DAG, LocalExecutor, task } from '../dist/index.js';
import { metadataMigrationProvider } from '../dist/storage/migrations.js';
import { encodeStoredTaskId } from '../dist/storage/task-identity.js';

test('populated bundle and asset queues migrate with catchup and consumption respected', { timeout: 60_000 }, async () => {
  const store = createSqliteMetadataStore(':memory:');
  try {
    const makeDag = (dagId, catchup) => new DAG({ dagId, catchup, tasks: [task('work', () => 1)] });
    const live = makeDag('live', false);
    await new LocalExecutor({ metadataStore: store }).run(live, { runId: 'run' });
    for (const dag of [makeDag('historical', true), makeDag('stale', false)]) {
      await store.saveDagDefinition(dag.toDefinition());
    }
    const migrator = new Migrator({ db: store.db, provider: metadataMigrationProvider });
    const down = await migrator.migrateTo('20261213_0028_dag_version_history');
    assert.equal(down.error, undefined, down.error?.stack);
    const registered = '2026-01-02T00:00:00.000Z';
    await store.db.updateTable('dags').set({ bundle_name: 'active', bundle_version: 'v2' })
      .where('dag_id', '=', 'live').execute();
    await store.db.updateTable('dags').set({ bundle_name: 'retired', is_stale: 1 })
      .where('dag_id', '=', 'stale').execute();
    await store.db.insertInto('dag_bundle_versions').values([
      { bundle_name: 'active', bundle_version: 'v1', archive: '{}', created_at: '2026-01-01', last_refreshed: '2026-01-01' },
      { bundle_name: 'active', bundle_version: 'v2', archive: '{}', created_at: '2026-01-02', last_refreshed: '2026-01-03' },
      { bundle_name: 'retired', bundle_version: 'v1', archive: '{}', created_at: '2026-01-01', last_refreshed: null },
    ]).execute();
    await store.db.insertInto('assets').values({ uri: 'test://history', name: 'history', extra_json: '{}',
      created_at: registered, updated_at: registered }).execute();
    await store.db.insertInto('asset_aliases').values({ alias_name: 'updates', created_at: registered,
      updated_at: registered }).execute();
    await store.db.insertInto('asset_dag_consumers').values(['live', 'historical'].map((dag_id) => ({
      dag_id, asset_uri: 'test://history', registered_at: registered,
    }))).execute();
    await store.db.insertInto('asset_alias_dag_consumers').values({ dag_id: 'live', alias_name: 'updates',
      registered_at: registered }).execute();
    const events = Array.from({ length: 305 }, (_, index) => ({
      event_id: 'event_' + String(index).padStart(3, '0'), asset_uri: 'test://history',
      timestamp: index === 0 ? '2026-01-01T00:00:00.000Z' : '2026-01-03T00:00:00.000Z', extra_json: '{}',
    }));
    for (let offset = 0; offset < events.length; offset += 50) {
      const batch = events.slice(offset, offset + 50);
      await store.db.insertInto('asset_events').values(batch).execute();
      await store.db.insertInto('asset_alias_event_links')
        .values(batch.map(({ event_id }) => ({ alias_name: 'updates', event_id }))).execute();
    }
    await store.db.insertInto('asset_event_consumptions').values({ event_id: 'event_001',
      consumer_dag_id: 'live', dag_id: 'live', run_id: 'run', consumed_at: registered }).execute();
    const up = await migrator.migrateToLatest();
    assert.equal(up.error, undefined, up.error?.stack);
    const bundles = await store.db.selectFrom('dag_bundles').select(['name', 'active', 'version', 'last_refreshed'])
      .orderBy('name').execute();
    assert.deepEqual(bundles, [
      { name: 'active', active: 1, version: 'v2', last_refreshed: '2026-01-03' },
      { name: 'retired', active: 0, version: 'v1', last_refreshed: '2026-01-01' },
    ]);
    const queued = await store.db.selectFrom('asset_dag_run_queue').select(['target_dag_id', 'asset_event_id']).execute();
    assert.equal(queued.filter((row) => row.target_dag_id === 'live').length, 303);
    assert.equal(queued.filter((row) => row.target_dag_id === 'historical').length, 305);
    assert.ok(!queued.some((row) => row.target_dag_id === 'live' && ['event_000', 'event_001'].includes(row.asset_event_id)));
  } finally { await store.close(); }
});

test('asset migrations retain history when older identities cannot represent it', async () => {
  const store = createSqliteMetadataStore(':memory:');
  try {
    const source = { asset: asset('test://identity'), sourceDagId: 'producer', sourceRunId: 'run',
      sourceTaskId: 'publish', sourceMapIndex: -1 };
    await store.createAssetEvent({ ...source, eventId: 'first', extra: { version: 1 } });
    await store.createAssetEvent({ ...source, eventId: 'second', extra: { version: 2 } });
    const migrator = new Migrator({ db: store.db, provider: metadataMigrationProvider });
    const down = await migrator.migrateTo('20261213_0012_task_triggers');
    assert.match(down.error?.message ?? '', /distinct payloads must be archived/);
    assert.equal((await store.db.selectFrom('asset_events').select('event_id').execute()).length, 2);
    await store.db.deleteFrom('asset_events').where('event_id', '=', 'second').execute();
    assert.equal((await migrator.migrateToLatest()).error, undefined);
    await store.db.updateTable('asset_events').set({ source_task_id: encodeStoredTaskId('publish', 'loop', 1) })
      .where('event_id', '=', 'first').execute();
    const region = await migrator.migrateTo('20261216_0074_asset_dag_references');
    assert.match(region.error?.message ?? '', /loop regions must be archived/);
    await store.db.updateTable('asset_events').set({ source_task_id: 'publish' }).where('event_id', '=', 'first').execute();
    assert.equal((await migrator.migrateToLatest()).error, undefined);
  } finally { await store.close(); }
});
