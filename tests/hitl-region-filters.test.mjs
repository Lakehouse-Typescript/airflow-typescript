import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import {
  createPostgresMetadataStore, createSqliteMetadataStore, DAG, LocalExecutor, task, taskGroup,
} from '../dist/index.js';
import { createManualDagRun } from '../dist/manual-dag-run-service.js';

for (const dialect of ['sqlite', 'postgres']) {
  test(`${dialect} filters human input by team and loop region`, {
    skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL, timeout: 40_000,
  }, async () => {
    const previous = process.env.AIRFLOW__CORE__MULTI_TEAM;
    process.env.AIRFLOW__CORE__MULTI_TEAM = 'true';
    const store = dialect === 'sqlite' ? createSqliteMetadataStore(':memory:')
      : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
    const suffix = randomUUID().replaceAll('-', '').slice(0, 12);
    const teams = ['review_' + suffix, 'ops_' + suffix];
    const ids = ['loop_' + suffix, 'plain_' + suffix];
    const bundles = ['loop_bundle_' + suffix, 'plain_bundle_' + suffix];
    const request = ({ requestInput }) => requestInput({ subject: 'Review', options: ['yes', 'no'] });
    const loop = taskGroup('review', () => task('work', request))
      .loop({ maxIterations: 2, until: () => true });
    const dags = [
      new DAG({ dagId: ids[0], teamName: teams[0], tasks: [loop] }),
      new DAG({ dagId: ids[1], teamName: teams[1], tasks: [task('work', request)] }),
    ];
    try {
      await store.syncTeams(teams);
      const executor = new LocalExecutor({ metadataStore: store });
      for (const [index, dag] of dags.entries()) {
        const bundleName = bundles[index];
        const bundleVersion = 'a'.repeat(64);
        const root = '/virtual/' + bundleName;
        await store.saveDagDefinition(dag.toDefinition(), new Date(),
          { root, file: root + '/dag.ts', bundleName, bundleVersion },
          { bundleName, bundleVersion, archive: 'archive', teamName: teams[index] });
        const { record } = await createManualDagRun(store, {
          dagId: dag.dagId, runId: 'run', logicalDate: null, triggeredBy: 'cli',
        });
        await executor.runPersisted(dag, record);
      }
      const details = await store.listHITLDetails('~', '~', { teams: [teams[0]], orderBy: ['subject'] });
      assert.equal(details.totalEntries, 1);
      const detail = details.items[0];
      assert.ok(detail.regionId);
      assert.equal(detail.regionIndex, 1);
      assert.equal((await store.listHITLDetails(ids[0], 'run', {
        regionId: detail.regionId, regionIndex: 1, taskId: 'review.work',
      })).totalEntries, 1);
      assert.equal((await store.listHITLDetails('~', '~', { regionId: null, regionIndex: null })).totalEntries, 1);
      assert.equal((await store.listHITLDetails('~', '~', { teams: [teams[1]] })).items[0].dagId, ids[1]);
      assert.equal((await store.listHITLDetails('~', '~', { regionId: 'missing', regionIndex: 1 })).totalEntries, 0);
      await assert.rejects(store.listHITLDetails('~', '~', { regionIndex: -2 }), /region_index/);
      await assert.rejects(store.listHITLDetails('~', '~', { regionId: '' }), /Region ID/);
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
