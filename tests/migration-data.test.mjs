import assert from 'node:assert/strict';
import test from 'node:test';
import { Migrator } from 'kysely/migration';
import { asset, createSqliteMetadataStore } from '../dist/index.js';
import { metadataMigrationProvider } from '../dist/storage/migrations.js';

test('asset identity migrations preserve direct and aliased event history across pages', { timeout: 30_000 }, async () => {
  const store = createSqliteMetadataStore(':memory:');
  try {
    const output = asset('test://legacy');
    const source = { asset: output, sourceDagId: 'producer', sourceRunId: 'run', sourceTaskId: 'publish',
      sourceMapIndex: -1, extra: { region: 'eu' } };
    const direct = await store.createAssetEvent({ ...source, eventId: 'direct' });
    const aliased = await store.createAssetEvent({ ...source, eventId: 'aliased', aliases: ['daily'] });
    assert.notEqual(direct.eventId, aliased.eventId);
    const migrator = new Migrator({ db: store.db, provider: metadataMigrationProvider });
    const down = await migrator.migrateTo('20261216_0074_asset_dag_references');
    assert.equal(down.error, undefined);
    const template = await store.db.selectFrom('asset_events').selectAll().where('event_id', '=', 'aliased')
      .executeTakeFirstOrThrow();
    const rows = Array.from({ length: 251 }, (_, index) => ({
      ...template, event_id: 'legacy_' + String(index).padStart(3, '0'), source_run_id: 'run_' + index,
    }));
    for (let offset = 0; offset < rows.length; offset += 50) {
      const batch = rows.slice(offset, offset + 50);
      await store.db.insertInto('asset_events').values(batch).execute();
      await store.db.insertInto('asset_alias_event_links')
        .values(batch.map((row) => ({ alias_name: 'daily', event_id: row.event_id }))).execute();
    }
    const up = await migrator.migrateToLatest();
    assert.equal(up.error, undefined, up.error?.stack);
    const identities = await store.db.selectFrom('asset_events').select(['event_id', 'source_identity']).execute();
    assert.equal(identities.length, 253);
    assert.deepEqual(identities.filter((row) => row.source_identity === null).map((row) => row.event_id), ['direct']);
    assert.equal(new Set(identities.map((row) => row.source_identity)).size, 253);
    assert.equal((await migrator.migrateTo('20261216_0083_variable_encryption')).error, undefined);
    const restored = await migrator.migrateToLatest();
    assert.equal(restored.error, undefined, restored.error?.stack);
    assert.equal((await store.db.selectFrom('asset_events').select('event_id').execute()).length, 253);
  } finally { await store.close(); }
});
