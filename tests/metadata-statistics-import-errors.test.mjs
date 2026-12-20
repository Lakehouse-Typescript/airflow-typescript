import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import { createPostgresMetadataStore, createSqliteMetadataStore, DAG, LocalExecutor, task } from '../dist/index.js';
import { createManualDagRun } from '../dist/manual-dag-run-service.js';

for (const dialect of ['sqlite', 'postgres']) {
  test(`${dialect} lists DAG statistics and current import errors by team`, {
    skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL,
  }, async () => {
    const previous = process.env.AIRFLOW__CORE__MULTI_TEAM;
    process.env.AIRFLOW__CORE__MULTI_TEAM = 'true';
    const store = dialect === 'sqlite' ? createSqliteMetadataStore(':memory:')
      : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
    const suffix = randomUUID().replaceAll('-', '').slice(0, 12);
    const teams = ['stats_a_' + suffix, 'stats_b_' + suffix];
    const bundles = ['stats_bundle_a_' + suffix, 'stats_bundle_b_' + suffix];
    const ids = ['stats_a_' + suffix, 'stats_b_' + suffix, 'stats_public_' + suffix];
    const version = 'a'.repeat(64);
    const date = new Date('2026-01-01T00:00:00Z');
    const errors = [
      { relativeFileloc: 'alpha/broken.mjs', message: 'alpha', stack: 'alpha stack' },
      { relativeFileloc: 'beta/broken.mjs', message: 'beta', stack: null },
    ];
    try {
      await store.syncTeams(teams);
      const dags = ids.map((dagId) => new DAG({ dagId, tasks: [task('work', () => 1)] }));
      for (let index = 0; index < 2; index++) {
        const bundleName = bundles[index];
        const root = '/virtual/' + bundleName;
        await store.saveDagDefinition(dags[index].toDefinition(), date,
          { root, file: root + '/dag.ts', bundleName, bundleVersion: version },
          { bundleName, bundleVersion: version, archive: 'archive', teamName: teams[index] });
      }
      await store.saveDagDefinition(dags[2].toDefinition());
      const { record } = await createManualDagRun(store, {
        dagId: ids[0], runId: 'complete', logicalDate: null, triggeredBy: 'cli',
      });
      await new LocalExecutor({ metadataStore: store }).runPersisted(dags[0], record);
      await createManualDagRun(store, { dagId: ids[0], runId: 'queued', logicalDate: null, triggeredBy: 'cli' });
      const stats = await store.listDagRunStats([ids[2], ids[0], ids[1], ids[0], 'missing'], [teams[0]]);
      assert.deepEqual(stats, [
        { dagId: ids[0], states: [{ state: 'queued', count: 1 }, { state: 'success', count: 1 }] },
        { dagId: ids[2], states: [] },
      ]);
      assert.deepEqual(await store.listDagRunStats([], []), []);
      assert.deepEqual(await store.listDagRunStats([ids[1]], []), []);
      const manyTeams = [...Array.from({ length: 101 }, (_, index) => 'other_' + index), teams[0]];
      assert.deepEqual(await store.listDagRunStats([ids[0], ids[1]], manyTeams), [stats[0]]);
      await assert.rejects(store.listDagRunStats('bad'), /must be an array/);
      await assert.rejects(store.listDagRunStats(['']), /1 through 250/);
      await assert.rejects(store.listDagRunStats(['a'.repeat(251)]), /1 through 250/);

      await store.saveDagImportErrors(bundles[0], version, errors, date);
      await store.saveDagImportErrors(bundles[1], version, [
        { relativeFileloc: 'other.mjs', message: 'other', stack: 'other stack' },
      ], date);
      const page = await store.listDagImportErrors({
        visibleTeams: [teams[0]], filenamePattern: '%/broken.mjs', filenamePrefixPattern: 'alpha|beta',
        orderBy: ['-filename'], limit: 1,
      });
      assert.equal(page.totalEntries, 2);
      assert.equal(page.items[0].filename, 'beta/broken.mjs');
      assert.equal(page.items[0].stackTrace, 'beta');
      const byStack = await store.listDagImportErrors({ bundleName: bundles[0], orderBy: ['-stacktrace'] });
      assert.deepEqual(byStack.items.map((item) => item.stackTrace), ['beta', 'alpha stack']);
      const byBundle = await store.listDagImportErrors({ visibleTeams: teams, orderBy: ['bundle_name', 'filename'] });
      assert.deepEqual(byBundle.items.map((item) => item.bundleName), [bundles[0], bundles[0], bundles[1]]);
      const sortValues = {
        id: (item) => item.id, import_error_id: (item) => item.id, timestamp: (item) => item.createdAt.getTime(),
        filename: (item) => item.filename, source_reference: () => null,
        bundle_name: (item) => item.bundleName, stacktrace: (item) => item.stackTrace,
      };
      for (const [field, select] of Object.entries(sortValues)) {
        const sorted = await store.listDagImportErrors({ visibleTeams: teams, orderBy: [field] });
        const actual = sorted.items.map(select);
        const expected = [...actual].sort((a, b) => typeof a === 'number'
          ? a - b : String(a ?? '').localeCompare(String(b ?? '')));
        assert.deepEqual(actual, expected, field);
      }
      const first = (await store.listDagImportErrors({
        bundleName: bundles[0], filename: 'alpha/broken.mjs', orderBy: ['timestamp', 'source_reference'],
      })).items[0];
      assert.deepEqual(await store.getDagImportError(first.id), first);
      assert.equal(await store.getDagImportError(Number.MAX_SAFE_INTEGER), null);
      await assert.rejects(store.getDagImportError(0), /positive safe integer/);
      await assert.rejects(store.listDagImportErrors({ orderBy: [] }), /sort fields/);
      await assert.rejects(store.listDagImportErrors({ orderBy: ['missing'] }), /sort fields/);
      await assert.rejects(store.listDagImportErrors({ filenamePattern: 'a'.repeat(2001) }), /filenamePattern/);
      assert.equal((await store.listDagImportErrors({ visibleTeams: [] })).totalEntries, 0);
      assert.equal((await store.listDagImportErrors({ visibleTeams: manyTeams })).totalEntries, 2);
      await store.saveDagImportErrors(bundles[0], version, errors, new Date('2026-02-01T00:00:00Z'));
      assert.deepEqual(await store.getDagImportError(first.id), first);
      await store.saveDagImportErrors(bundles[0], version, [], date);
      assert.equal(await store.getDagImportError(first.id), null);
      assert.equal((await store.listDagImportErrors({ visibleTeams: [teams[1]] })).totalEntries, 1);
    } finally {
      try {
        for (const id of ids) await store.deleteDagDefinition(id);
        for (const bundle of bundles) {
          await store.db.deleteFrom('dag_bundle_versions').where('bundle_name', '=', bundle).execute();
          await store.db.deleteFrom('dag_bundles').where('name', '=', bundle).execute();
        }
        for (const team of teams) await store.deleteTeam(team);
      } finally {
        await store.close();
        if (previous === undefined) delete process.env.AIRFLOW__CORE__MULTI_TEAM;
        else process.env.AIRFLOW__CORE__MULTI_TEAM = previous;
      }
    }
  });
}
