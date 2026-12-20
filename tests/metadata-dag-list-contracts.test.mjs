import assert from 'node:assert/strict';
import test from 'node:test';
import { asset, createSqliteMetadataStore, DAG, task } from '../dist/index.js';

test('DAG lists combine bundle, import error, stale and asset filters', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const source = asset('test://orders', { name: 'orders' });
  const versions = ['a'.repeat(64), 'b'.repeat(64)];
  const list = async (options) => (await store.listDagDefinitions(options)).items.map((item) => item.definition.dagId);
  try {
    for (const [index, dagId] of ['alpha', 'beta'].entries()) {
      const bundleName = 'bundle_' + dagId;
      const dag = new DAG({ dagId, ...(index === 1 ? { schedule: source } : {}), tasks: [task('work', () => 1)] });
      await store.saveDagDefinition(dag.toDefinition(), new Date(), {
        root: '/virtual', file: `/virtual/${dagId}.mjs`, bundleName, bundleVersion: versions[index],
      }, { bundleName, bundleVersion: versions[index], archive: 'snapshot' });
    }
    await store.saveDagImportErrors('bundle_alpha', versions[0], [
      { relativeFileloc: 'alpha.mjs', message: 'Import failed', stack: null },
    ]);
    assert.deepEqual(await list({ bundleName: 'bundle_alpha' }), ['alpha']);
    assert.deepEqual(await list({ bundleVersion: versions[1] }), ['beta']);
    assert.deepEqual(await list({ hasImportErrors: true }), ['alpha']);
    assert.deepEqual(await list({ hasImportErrors: false }), ['beta']);
    assert.deepEqual(await list({ assetDependency: 'orders' }), ['beta']);
    assert.deepEqual(await list({ hasAssetSchedule: false }), ['alpha']);
    assert.deepEqual(await list({ dagRunStartDateGte: new Date(0) }), []);
    await store.syncDagSourceDefinitions('/virtual', [], [], 'bundle_beta');
    assert.deepEqual(await list({ excludeStale: true }), ['alpha']);
    assert.deepEqual(await list({ excludeStale: false }), ['alpha', 'beta']);
  } finally { await store.close(); }
});
