import assert from 'node:assert/strict';
import test from 'node:test';
import { createSqliteMetadataStore, DAG, task } from '../dist/index.js';

test('DAG version queries filter and order published bundles and validate selectors', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const setting = 'AIRFLOW__CORE__MULTI_TEAM';
  const previous = process.env[setting];
  process.env[setting] = 'true';
  try {
    await store.syncTeams(['finance', 'ops']);
    for (const [dagId, teamName, versions] of [['alpha', 'finance', 2], ['beta', 'ops', 1]]) {
      for (let number = 1; number <= versions; number++) {
        const dag = new DAG({ dagId, tasks: Array.from({ length: number }, (_, i) => task('task_' + i, () => i)) });
        const bundleName = 'bundle_' + dagId;
        const bundleVersion = String(number).repeat(64);
        await store.saveDagDefinition(dag.toDefinition(), new Date(`2026-01-0${number}T00:00:00Z`), {
          root: '/virtual/' + dagId, file: '/virtual/' + dagId + '/dag.ts', bundleName, bundleVersion,
        }, { bundleName, bundleVersion, archive: 'archive', teamName });
      }
    }
    const all = await store.listDagVersions(null, { orderBy: ['dag_id', '-version_number', 'created_at'] });
    assert.deepEqual(all.items.map((v) => [v.dagId, v.versionNumber]), [['alpha', 2], ['alpha', 1], ['beta', 1]]);
    const values = {
      id: (v) => v.id, dag_id: (v) => v.dagId, version_number: (v) => v.versionNumber,
      bundle_name: (v) => v.bundleName ?? '', bundle_version: (v) => v.bundleVersion ?? '',
      created_at: (v) => v.createdAt.getTime(),
    };
    for (const [field, select] of Object.entries(values)) {
      for (const descending of [false, true]) {
        const sorted = await store.listDagVersions(null, { orderBy: [(descending ? '-' : '') + field] });
        const actual = sorted.items.map(select);
        const expected = [...actual].sort((a, b) => {
          const comparison = typeof a === 'number' ? a - b : a.localeCompare(b);
          return descending ? -comparison : comparison;
        });
        assert.deepEqual(actual, expected, field);
      }
    }
    const filtered = await store.listDagVersions(null, { visibleTeams: ['finance'], bundleName: 'bundle_alpha',
      bundleNamePrefixPattern: 'bundle_', bundleNamePattern: 'bundle_%', bundleVersion: '2'.repeat(64), versionNumber: 2,
      orderBy: ['-bundle_name', 'bundle_version', 'id'], limit: 1 });
    assert.equal(filtered.totalEntries, 1);
    assert.equal(filtered.items[0].versionNumber, 2);
    const page = await store.listDagVersions('alpha', { orderBy: ['-version_number'], offset: 1, limit: 1 });
    assert.equal(page.totalEntries, 2);
    assert.equal(page.items[0].versionNumber, 1);
    assert.equal((await store.getDagVersion('alpha', 2)).id, filtered.items[0].id);
    assert.equal(await store.getDagVersion('alpha', 3), null);
    await assert.rejects(store.listDagVersions(''), /DAG ID/);
    await assert.rejects(store.listDagVersions(null, { orderBy: [] }), /sort fields/);
    await assert.rejects(store.listDagVersions(null, { orderBy: ['missing'] }), /sort fields/);
    await assert.rejects(store.listDagVersions(null, { versionNumber: 0 }), /version number/);
    await assert.rejects(store.getDagVersion('', 1), /DAG ID/);
    await assert.rejects(store.getDagVersion('alpha', 0), /version number/);
    await assert.rejects(store.getLatestDagVersions(['']), /DAG ID/);
    assert.equal((await store.getLatestDagVersions(['alpha', 'alpha', 'beta'])).size, 2);
  } finally {
    if (previous === undefined) delete process.env[setting];
    else process.env[setting] = previous;
    await store.close();
  }
});
