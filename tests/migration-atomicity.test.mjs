import assert from 'node:assert/strict';
import { sql } from 'kysely';
import test from 'node:test';
import { createSqliteMetadataStore } from '../dist/index.js';
import { metadataMigrationProvider } from '../dist/storage/migrations.js';

test('direct asset team migrations roll back partial schema changes', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const columns = async (table) => (await sql`select name from pragma_table_info(${table})`.execute(store.db))
    .rows.map((row) => row.name);
  try {
    await store.initialize();
    const migration = (await metadataMigrationProvider.getMigrations())['20261216_0089_asset_team_access'];
    await migration.down(store.db);
    await store.db.schema.alterTable('asset_events').addColumn('source_team_name', 'text').execute();
    await assert.rejects(migration.up(store.db), /duplicate column/);
    assert.ok(!(await columns('asset_dag_references')).includes('producer_teams_json'));
    assert.ok(!(await columns('asset_dag_references')).includes('allow_global'));
    await store.db.schema.alterTable('asset_events').dropColumn('source_team_name').execute();
    await migration.up(store.db);
    assert.ok((await columns('asset_dag_references')).includes('producer_teams_json'));
    assert.ok((await columns('asset_events')).includes('source_team_name'));
  } finally { await store.close(); }
});
