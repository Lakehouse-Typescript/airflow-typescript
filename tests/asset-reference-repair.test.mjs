import assert from 'node:assert/strict';
import test from 'node:test';
import { asset, createSqliteMetadataStore, DAG, task } from '../dist/index.js';

test('republishing an unchanged DAG repairs stale asset reference ownership', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const orders = asset('test://reference-repair/orders');
  const dag = new DAG({ dagId: 'reference_repair', schedule: orders,
    tasks: [task('publish', () => 1, { outlets: [orders] })] });
  const references = () => store.db.selectFrom('asset_dag_references')
    .select(['reference_kind', 'team_name']).where('dag_id', '=', dag.dagId).orderBy('reference_kind').execute();
  const version = () => store.db.selectFrom('dags').select('version_number')
    .where('dag_id', '=', dag.dagId).executeTakeFirstOrThrow();
  try {
    await store.saveDagDefinition(dag.toDefinition());
    const original = await references();
    const originalVersion = await version();
    assert.equal(original.length, 2);
    await store.db.updateTable('asset_dag_references').set({ team_name: 'old-team' })
      .where('dag_id', '=', dag.dagId).execute();
    await store.saveDagDefinition(dag.toDefinition());
    assert.deepEqual(await references(), original);
    assert.deepEqual(await version(), originalVersion);
  } finally { await store.close(); }
});
