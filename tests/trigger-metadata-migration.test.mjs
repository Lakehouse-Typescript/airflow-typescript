import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import { Migrator } from 'kysely/migration';
import pg from 'pg';
import { createPostgresMetadataStore, createSqliteMetadataStore, DAG, LocalExecutor, task } from '../dist/index.js';
import { metadataMigrationProvider } from '../dist/storage/migrations.js';

for (const dialect of ['sqlite', 'postgres']) {
  test(`${dialect} upgrades deferred task trigger references from legacy metadata`, {
    skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL, timeout: 60_000,
  }, async () => {
    const schema = 'trigger_migration_' + randomUUID().replaceAll('-', '');
    const admin = dialect === 'postgres' ? new pg.Client({ connectionString: process.env.AIRFLOW_TEST_POSTGRES_URL }) : null;
    let url = process.env.AIRFLOW_TEST_POSTGRES_URL;
    if (admin !== null) {
      await admin.connect();
      await admin.query(`CREATE SCHEMA "${schema}"`);
      const parsed = new URL(url);
      parsed.searchParams.set('options', [parsed.searchParams.get('options'), `-c search_path=${schema}`].filter(Boolean).join(' '));
      url = parsed.href;
    }
    const store = dialect === 'sqlite' ? createSqliteMetadataStore(':memory:')
      : createPostgresMetadataStore(url);
    const dagId = 'legacy_trigger_' + randomUUID();
    const dag = new DAG({ dagId, tasks: [
      task('waiting', (context) => context.defer({ type: 'example.wait', args: {} })),
      task('orphan', () => 'done'),
    ] });
    try {
      await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
      const trigger = await store.db.selectFrom('task_triggers').selectAll().where('dag_id', '=', dagId)
        .executeTakeFirstOrThrow();
      const migrator = new Migrator({ db: store.db, provider: metadataMigrationProvider,
        ...(admin === null ? {} : { migrationTableSchema: schema }) });
      const down = await migrator.migrateTo('20261214_0052_task_instance_execution_metadata');
      assert.equal(down.error, undefined, down.error?.stack);
      await store.db.updateTable('task_instances').set({ state: 'deferred' })
        .where('dag_id', '=', dagId).where('task_id', '=', 'orphan').execute();
      const up = await migrator.migrateToLatest();
      assert.equal(up.error, undefined, up.error?.stack);
      const rows = await store.db.selectFrom('task_instances')
        .select(['task_id', 'trigger_api_id', 'trigger_type', 'trigger_created_at', 'triggerer_instance_id'])
        .where('dag_id', '=', dagId).execute();
      const apiId = await store.db.selectFrom('task_trigger_api_ids').select('api_id')
        .where('trigger_id', '=', trigger.trigger_id).executeTakeFirstOrThrow();
      assert.deepEqual(rows.find((row) => row.task_id === 'waiting'), { task_id: 'waiting',
        trigger_api_id: apiId.api_id, trigger_type: trigger.trigger_type, trigger_created_at: trigger.created_at,
        triggerer_instance_id: trigger.lease_owner });
      assert.deepEqual(rows.find((row) => row.task_id === 'orphan'), { task_id: 'orphan',
        trigger_api_id: null, trigger_type: null, trigger_created_at: null, triggerer_instance_id: null });
    } finally {
      try { await store.close(); } finally {
        if (admin !== null) {
          try { await admin.query(`DROP SCHEMA "${schema}" CASCADE`); } finally { await admin.end(); }
        }
      }
    }
  });
}
