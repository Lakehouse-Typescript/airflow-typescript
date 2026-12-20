import assert from 'node:assert/strict';
import test from 'node:test';
import { Migrator } from 'kysely/migration';
import { createSqliteMetadataStore, DAG, LocalExecutor, task } from '../dist/index.js';
import { metadataMigrationProvider } from '../dist/storage/migrations.js';
import { createTaskInstanceId } from '../dist/task-instance-id.js';

test('human input identity migration backfills every page of requests', async () => {
  const store = createSqliteMetadataStore(':memory:');
  try {
    const dag = new DAG({ dagId: 'legacy_hitl', tasks: [task('work', () => 1)] });
    await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    const instance = await store.getTaskInstance(dag.dagId, 'run', 'work');
    const migrator = new Migrator({ db: store.db, provider: metadataMigrationProvider });
    assert.equal((await migrator.migrateTo('20261216_0076_pool_api_ids')).error, undefined);
    const rows = Array.from({ length: 101 }, (_, index) => ({
      dag_id: dag.dagId, run_id: 'run', task_id: 'work', map_index: -1,
      region_id: null, region_index: null, try_number: instance.tryNumber, request_index: index,
      subject: 'Review ' + index, options_json: '["yes","no"]', body: null, defaults_json: null,
      multiple: 0, params_json: '{}', assigned_users_json: '[]', created_at: new Date().toISOString(),
      responded_at: null, responded_by_json: null, chosen_options_json: null, params_input_json: '{}', timed_out: 0,
    }));
    for (let offset = 0; offset < rows.length; offset += 25) {
      await store.db.insertInto('hitl_details').values(rows.slice(offset, offset + 25)).execute();
    }
    const up = await migrator.migrateToLatest();
    assert.equal(up.error, undefined, up.error?.stack);
    const migrated = await store.db.selectFrom('hitl_details').select(['request_index', 'task_instance_id'])
      .orderBy('request_index').execute();
    const id = createTaskInstanceId(instance);
    assert.equal(migrated.length, 101);
    assert.ok(migrated.every((row, index) => row.request_index === index && row.task_instance_id === id));
  } finally { await store.close(); }
});

test('team ownership migration adopts legacy connections and rolls back on pool conflicts', async () => {
  const store = createSqliteMetadataStore(':memory:');
  try {
    await store.initialize();
    const migrator = new Migrator({ db: store.db, provider: metadataMigrationProvider });
    const before = '20261216_0087_team_pool_ownership';
    assert.equal((await migrator.migrateTo(before)).error, undefined);
    await store.db.insertInto('teams').values({ name: 'alpha' }).execute();
    await store.db.insertInto('pools').values([
      { pool_name: 'default_pool_alpha', slots: 3, description: 'Existing', include_deferred: 0, team_name: 'alpha' },
      { pool_name: 'default_pool_gamma', slots: 3, description: 'Global', include_deferred: 0, team_name: null },
    ]).execute();
    await store.db.insertInto('connections').values([
      { conn_id: 'first', conn_type: 'example', team_name: 'alpha' },
      { conn_id: 'second', conn_type: 'example', team_name: 'beta' },
      { conn_id: 'third', conn_type: 'example', team_name: 'gamma' },
    ]).execute();
    const conflict = await migrator.migrateToLatest();
    assert.match(conflict.error.message, /conflicts with the team default pool/);
    assert.deepEqual((await store.db.selectFrom('teams').select('name').execute()).map((row) => row.name), ['alpha']);
    await store.db.deleteFrom('pools').where('pool_name', '=', 'default_pool_gamma').execute();
    const up = await migrator.migrateToLatest();
    assert.equal(up.error, undefined, up.error?.stack);
    const pools = await store.db.selectFrom('pools').select(['pool_name', 'team_name'])
      .where('team_name', 'is not', null).orderBy('pool_name').execute();
    assert.deepEqual(pools.map((row) => [row.pool_name, row.team_name]), [
      ['default_pool_alpha', 'alpha'], ['default_pool_beta', 'beta'], ['default_pool_gamma', 'gamma'],
    ]);
    const scoped = await migrator.migrateTo(before);
    assert.match(scoped.error.message, /Move team-scoped variables and connections/);
    await store.db.updateTable('connections').set({ team_name: null }).execute();
    assert.equal((await migrator.migrateTo(before)).error, undefined);
    assert.equal((await migrator.migrateToLatest()).error, undefined);
  } finally { await store.close(); }
});
