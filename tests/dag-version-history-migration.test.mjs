import assert from 'node:assert/strict';
import test from 'node:test';
import { Migrator } from 'kysely/migration';
import { createSqliteMetadataStore, DAG, task } from '../dist/index.js';
import { metadataMigrationProvider } from '../dist/storage/migrations.js';

test('legacy DAG definitions become versions with safe relative file locations', { timeout: 60_000 }, async () => {
  const store = createSqliteMetadataStore(':memory:');
  try {
    const dag = new DAG({ dagId: 'template', tasks: [task('work', () => 1)] });
    await store.saveDagDefinition(dag.toDefinition());
    const migrator = new Migrator({ db: store.db, provider: metadataMigrationProvider });
    const down = await migrator.migrateTo('20261213_0027_connections');
    assert.equal(down.error, undefined, down.error?.stack);
    const template = await store.db.selectFrom('dags').selectAll().executeTakeFirstOrThrow();
    const locations = [
      ['/dags', '/dags/team/work.ts', 'team/work.ts'],
      ['/dags', '/dags', null],
      ['/dags', '/other/work.ts', null],
      ['/dags', '/dags/../other/work.ts', null],
      [null, '/dags/work.ts', null],
      ['/dags', null, null],
      ['relative', '/dags/work.ts', null],
      ['/dags', 'relative/work.ts', null],
    ];
    for (const [index, [source_root, source_file]] of locations.entries()) {
      await store.db.insertInto('dags').values({ ...template, dag_id: 'legacy_' + index,
        source_root, source_file, bundle_name: 'bundle', bundle_version: 'v1' }).execute();
    }
    const up = await migrator.migrateToLatest();
    assert.equal(up.error, undefined, up.error?.stack);
    const versions = await store.db.selectFrom('dag_versions').selectAll().orderBy('dag_id').execute();
    assert.equal(versions.length, locations.length + 1);
    for (const [index, [, , expected]] of locations.entries()) {
      const version = versions.find((row) => row.dag_id === 'legacy_' + index);
      assert.equal(version.version_number, 1);
      assert.equal(version.relative_fileloc, expected);
      assert.equal(version.bundle_name, 'bundle');
      assert.equal(version.bundle_version, 'v1');
      assert.equal(version.version_data_json, template.definition_json);
      assert.equal(version.created_at, template.updated_at);
    }
    const dags = await store.db.selectFrom('dags').select('version_number').execute();
    assert.ok(dags.every((row) => row.version_number === 1));
  } finally { await store.close(); }
});
