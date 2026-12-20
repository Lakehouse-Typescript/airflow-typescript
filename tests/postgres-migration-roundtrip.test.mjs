import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import pg from 'pg';
import { sql } from 'kysely';
import { Migrator, NO_MIGRATIONS } from 'kysely/migration';
import { createPostgresMetadataStore } from '../dist/index.js';
import { metadataMigrationProvider } from '../dist/storage/migrations.js';

test('PostgreSQL migrations roll back and reapply in an isolated schema', {
  skip: !process.env.AIRFLOW_TEST_POSTGRES_URL, timeout: 120_000,
}, async () => {
  const admin = new pg.Pool({ connectionString: process.env.AIRFLOW_TEST_POSTGRES_URL });
  const schema = 'migration_' + randomUUID().replaceAll('-', '');
  const url = new URL(process.env.AIRFLOW_TEST_POSTGRES_URL);
  const options = url.searchParams.get('options');
  url.searchParams.set('options', '-c search_path=' + schema + (options ? ' ' + options : ''));
  const store = createPostgresMetadataStore(url.toString());
  let created = false;
  try {
    await admin.query('create schema "' + schema + '"');
    created = true;
    const current = await sql`select current_schema() as name`.execute(store.db);
    assert.equal(current.rows[0].name, schema);
    await store.initialize();
    const migrator = new Migrator({ db: store.db, provider: metadataMigrationProvider, migrationTableSchema: schema });
    const down = await migrator.migrateTo(NO_MIGRATIONS);
    assert.equal(down.error, undefined);
    assert.ok(down.results.length > 80);
    const up = await migrator.migrateToLatest();
    assert.equal(up.error, undefined);
    assert.equal(up.results.length, down.results.length);
    await store.createVariable('roundtrip', 'ready');
    assert.equal((await store.getVariable('roundtrip')).value, 'ready');
  } finally {
    await store.close();
    try { if (created) await admin.query('drop schema "' + schema + '" cascade'); }
    finally { await admin.end(); }
  }
});
