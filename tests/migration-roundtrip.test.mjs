import assert from 'node:assert/strict';
import test from 'node:test';
import { Migrator, NO_MIGRATIONS } from 'kysely/migration';
import { asset, createSqliteMetadataStore, DAG, task } from '../dist/index.js';
import { metadataMigrationProvider } from '../dist/storage/migrations.js';

test('SQLite migrations roll back and reapply on an isolated database', async () => {
  const store = createSqliteMetadataStore(':memory:');
  try {
    await store.initialize();
    const migrator = new Migrator({ db: store.db, provider: metadataMigrationProvider });
    const down = await migrator.migrateTo(NO_MIGRATIONS);
    assert.equal(down.error, undefined);
    assert.ok(down.results.length > 80 && down.results.every((row) => row.direction === 'Down' && row.status === 'Success'));
    const up = await migrator.migrateToLatest();
    assert.equal(up.error, undefined);
    assert.equal(up.results.length, down.results.length);
    assert.ok(up.results.every((row) => row.direction === 'Up' && row.status === 'Success'));
    await store.createVariable('roundtrip', 'ready');
    assert.equal((await store.getVariable('roundtrip')).value, 'ready');
  } finally { await store.close(); }
});

test('migration rollback preserves encrypted and team-owned data', async () => {
  const store = createSqliteMetadataStore(':memory:');
  try {
    await store.initialize();
    const migrator = new Migrator({ db: store.db, provider: metadataMigrationProvider });
    await store.createVariable('secret', 'value');
    await store.db.updateTable('variables').set({ is_encrypted: 1 }).where('variable_key', '=', 'secret').execute();
    const encrypted = await migrator.migrateTo('20261216_0082_dag_source_language');
    assert.match(encrypted.error.message, /decrypted before reverting/);
    await store.db.updateTable('variables').set({ is_encrypted: 0 }).where('variable_key', '=', 'secret').execute();
    assert.equal((await migrator.migrateToLatest()).error, undefined);
    await store.db.insertInto('teams').values({ name: 'finance' }).execute();
    await store.db.updateTable('variables').set({ team_name: 'finance' }).where('variable_key', '=', 'secret').execute();
    const scoped = await migrator.migrateTo('20261216_0087_team_pool_ownership');
    assert.match(scoped.error.message, /Move team-scoped variables/);
    await store.db.updateTable('variables').set({ team_name: null }).where('variable_key', '=', 'secret').execute();
    assert.equal((await migrator.migrateTo('20261216_0087_team_pool_ownership')).error, undefined);
    const team = await migrator.migrateTo('20261216_0086_reconcile_deadline_plans');
    assert.match(team.error.message, /Remove teams/);
    await store.db.deleteFrom('teams').where('name', '=', 'finance').execute();
    assert.equal((await migrator.migrateToLatest()).error, undefined);
    await store.db.updateTable('pools').set({ description: null }).where('pool_name', '=', 'default_pool').execute();
    const pool = await migrator.migrateTo('20261216_0079_dag_run_triggered_by');
    assert.match(pool.error.message, /Pool descriptions must be set/);
    await store.db.updateTable('pools').set({ description: 'Default' }).where('pool_name', '=', 'default_pool').execute();
    assert.equal((await migrator.migrateToLatest()).error, undefined);
  } finally { await store.close(); }
});

test('asset access migration preserves team settings until they are removed', async () => {
  const store = createSqliteMetadataStore(':memory:');
  try {
    const orders = asset('test://team-orders');
    const dag = new DAG({ dagId: 'asset_access', schedule: orders, tasks: [task('work', () => 1)] });
    await store.saveDagDefinition(dag.toDefinition());
    const event = await store.createAssetEvent({ asset: orders });
    const migrator = new Migrator({ db: store.db, provider: metadataMigrationProvider });
    const previous = '20261216_0088_team_resource_ownership';
    const reference = () => store.db.updateTable('asset_dag_references')
      .set({ producer_teams_json: '["finance"]' }).where('dag_id', '=', dag.dagId).execute();
    await reference();
    let down = await migrator.migrateTo(previous);
    assert.match(down.error.message, /Remove asset team access settings/);
    assert.equal((await store.db.selectFrom('asset_dag_references').select('producer_teams_json')
      .where('dag_id', '=', dag.dagId).executeTakeFirstOrThrow()).producer_teams_json, '["finance"]');
    await store.db.updateTable('asset_dag_references').set({ producer_teams_json: null })
      .where('dag_id', '=', dag.dagId).execute();
    await store.db.updateTable('asset_events').set({ source_consumer_teams_json: '["finance"]' })
      .where('event_id', '=', event.eventId).execute();
    down = await migrator.migrateTo(previous);
    assert.match(down.error.message, /Remove asset team access settings/);
    await store.db.updateTable('asset_events').set({ source_consumer_teams_json: null })
      .where('event_id', '=', event.eventId).execute();
    assert.equal((await migrator.migrateTo(previous)).error, undefined);
    assert.equal((await migrator.migrateToLatest()).error, undefined);
  } finally { await store.close(); }
});
