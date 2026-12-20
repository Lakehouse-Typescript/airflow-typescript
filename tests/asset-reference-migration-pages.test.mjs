import assert from 'node:assert/strict';
import test from 'node:test';
import { Migrator } from 'kysely/migration';
import { asset, createSqliteMetadataStore, DAG, task } from '../dist/index.js';
import { metadataMigrationProvider } from '../dist/storage/migrations.js';

test('asset reference migration restores every page and skips unregistered assets', { timeout: 60_000 }, async () => {
  const store = createSqliteMetadataStore(':memory:');
  try {
    const orders = asset('test://orders');
    const dag = new DAG({ dagId: 'template', schedule: orders, tasks: [task('work', () => 1, { outlets: [orders] })] });
    await store.saveDagDefinition(dag.toDefinition());
    const migrator = new Migrator({ db: store.db, provider: metadataMigrationProvider });
    const down = await migrator.migrateTo('20261216_0073_partition_rollup_fingerprint');
    assert.equal(down.error, undefined, down.error?.stack);
    const template = await store.db.selectFrom('dags').selectAll().executeTakeFirstOrThrow();
    const rows = Array.from({ length: 251 }, (_, index) => {
      const dagId = 'legacy_' + String(index).padStart(3, '0');
      const definition = JSON.parse(template.definition_json);
      definition.value.dagId = dagId;
      if (index === 0) {
        const work = definition.value.tasks[0];
        definition.value.tasks = Array.from({ length: 105 }, (_, taskIndex) => ({ ...work, taskId: 'work_' + taskIndex }));
      }
      if (index === 250) definition.value.assetScheduleDefinition.asset.uri = 'test://unregistered';
      return { ...template, dag_id: dagId, definition_json: JSON.stringify(definition) };
    });
    for (let offset = 0; offset < rows.length; offset += 50) {
      await store.db.insertInto('dags').values(rows.slice(offset, offset + 50)).execute();
    }
    const up = await migrator.migrateTo('20261216_0074_asset_dag_references');
    assert.equal(up.error, undefined, up.error?.stack);
    const references = await store.db.selectFrom('asset_dag_references')
      .select(['dag_id', 'reference_kind', 'task_id']).execute();
    assert.equal(references.length, 607);
    assert.equal(references.filter((row) => row.dag_id === 'legacy_000').length, 106);
    assert.deepEqual(references.filter((row) => row.dag_id === 'legacy_250').map((row) => row.reference_kind), ['outlet']);
  } finally { await store.close(); }
});
