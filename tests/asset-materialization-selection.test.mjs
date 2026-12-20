import assert from 'node:assert/strict';
import test from 'node:test';
import { AirflowApiServer, asset, assetAlias, createSqliteMetadataStore, DAG, task } from '../dist/index.js';
import { getDagDefinitionWarnings } from '../dist/dag-warnings.js';

test('asset materialization selects one active producer and reports ambiguous ownership', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
  const output = asset('test://orders');
  const materialize = async (id, run, status) => {
    const response = await api.app.inject({ method: 'POST', url: '/api/v2/assets/' + id + '/materialize',
      headers: { authorization: 'Bearer test' }, payload: { dag_run_id: run, logical_date: null } });
    assert.equal(response.statusCode, status, response.body);
    return response.json();
  };
  try {
    await store.registerAssets([output.toDefinition()]);
    const { assetId } = await store.getAssetRecordByUri(output.uri);
    await materialize(999999, 'missing', 404);
    assert.match((await materialize(assetId, 'orphan', 404)).detail, /No DAG materializes/);
    for (const id of ['producer_a', 'producer_b']) {
      const dag = new DAG({ dagId: id, isPausedUponCreation: false, tasks: [task('publish', () => 1, { outlets: [output] })] });
      await store.saveDagDefinition(dag.toDefinition());
      if (id === 'producer_a') assert.equal((await materialize(assetId, 'first', 200)).dag_id, id);
    }
    assert.match((await materialize(assetId, 'ambiguous', 409)).detail, /More than one DAG/);
    await store.db.updateTable('dags').set({ is_stale: 1 }).where('dag_id', '=', 'producer_b').execute();
    assert.equal((await materialize(assetId, 'active', 200)).dag_id, 'producer_a');
  } finally { await api.close(); await store.close(); }
});

test('asset warnings identify multiple names for the same URI', () => {
  const definitions = ['first', 'second'].map((name) => {
    const output = asset('test://same', { name });
    return new DAG({ dagId: name, schedule: assetAlias('updates').and(output), tasks: [task('work', () => 1)] }).toDefinition();
  });
  const warnings = getDagDefinitionWarnings(definitions, new Set(['default_pool']));
  assert.deepEqual(warnings.map(({ dagId, message }) => [dagId, message]), [
    ['first', "Asset URI 'test://same' is associated with multiple names: first, second."],
    ['second', "Asset URI 'test://same' is associated with multiple names: first, second."],
  ]);
});
