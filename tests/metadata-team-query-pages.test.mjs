import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import { createPostgresMetadataStore, createSqliteMetadataStore, DAG, LocalExecutor, task } from '../dist/index.js';

for (const dialect of ['sqlite', 'postgres']) {
  test(`${dialect} filters warnings and task instances with large team and resource selections`, {
    skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL,
  }, async () => {
    const previous = process.env.AIRFLOW__CORE__MULTI_TEAM;
    process.env.AIRFLOW__CORE__MULTI_TEAM = 'true';
    const store = dialect === 'sqlite' ? createSqliteMetadataStore(':memory:')
      : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
    const suffix = randomUUID().replaceAll('-', '').slice(0, 12);
    const teams = ['data_' + suffix, 'ops_' + suffix];
    const bundles = ['data_bundle_' + suffix, 'ops_bundle_' + suffix];
    const dagIds = ['data_' + suffix, 'ops_' + suffix, 'global_' + suffix];
    const version = 'a'.repeat(64);
    const many = (values) => [...Array.from({ length: 101 }, (_, index) => 'other_' + index), ...values];
    try {
      await store.syncTeams(teams);
      const executor = new LocalExecutor({ metadataStore: store });
      for (const [index, dagId] of dagIds.entries()) {
        const dag = new DAG({ dagId, tags: index === 0 ? ['daily', 'data'] : ['daily'], tasks: [task('work', () => 1),
          task('missing_pool', () => 2, { pool: 'missing_' + suffix })] });
        const bundleName = bundles[index];
        if (bundleName === undefined) {
          await store.saveDagDefinition(dag.toDefinition());
        } else {
          const root = '/virtual/' + bundleName;
          await store.saveDagDefinition(dag.toDefinition(), new Date(),
            { root, file: root + '/dag.ts', bundleName, bundleVersion: version },
            { bundleName, bundleVersion: version, archive: 'snapshot', teamName: teams[index] });
        }
        const result = await executor.run(dag, { runId: 'run', logicalDate: null });
        assert.equal(result.taskInstances.find((item) => item.taskId === 'work').state, 'success');
        assert.equal(result.taskInstances.find((item) => item.taskId === 'missing_pool').state, 'failed');
      }

      const warnings = async (visibleTeams) => (await store.listDagWarnings({
        visibleTeams, warningType: 'non-existent pool',
      })).items.filter((item) => dagIds.includes(item.dagId)).map((item) => item.dagId).sort();
      assert.deepEqual(await warnings([]), [dagIds[2]]);
      assert.deepEqual(await warnings(many([teams[0]])), [dagIds[0], dagIds[2]].sort());

      const work = await store.listTaskInstancesBatch({ dagIds, taskIds: ['work'] });
      const expected = work.filter((item) => item.dagId !== dagIds[1]);
      const selection = { dagIds, taskIds: ['work'], visibleTeams: many([teams[0]]),
        pools: many([...new Set(work.map((item) => item.pool))]),
        queues: many([...new Set(work.map((item) => item.queue))]),
        executors: many([...new Set(work.map((item) => item.executor))]) };
      const selected = await store.listTaskInstancesBatch(selection);
      assert.deepEqual(selected.map((item) => item.dagId).sort(), expected.map((item) => item.dagId).sort());
      assert.equal(await store.countTaskInstancesBatch(selection), 2);
      const visited = [];
      await store.visitTaskInstanceSummariesBatch(selection, (item) => visited.push(item.dagId));
      assert.deepEqual(visited.sort(), expected.map((item) => item.dagId).sort());

      const runs = async (filters) => (await store.listDagRunBatchRecords({ dagIds, ...filters }))
        .items.map((item) => item.dagRun.dagId).sort();
      assert.deepEqual(await runs({ tags: ['daily', 'data'], tagsMatchMode: 'all' }), [dagIds[0]]);
      assert.deepEqual(await runs({ tags: ['data', 'missing'], tagsMatchMode: 'any' }), [dagIds[0]]);
      assert.deepEqual(await runs({ teams: [teams[0]], tags: ['daily'] }), [dagIds[0]]);
    } finally {
      try {
        for (const dagId of dagIds) await store.deleteDagDefinition(dagId);
        for (const name of bundles) {
          await store.db.deleteFrom('dag_bundle_versions').where('bundle_name', '=', name).execute();
          await store.db.deleteFrom('dag_bundles').where('name', '=', name).execute();
        }
        for (const team of teams) await store.deleteTeam(team);
      } finally {
        await store.close();
        if (previous === undefined) delete process.env.AIRFLOW__CORE__MULTI_TEAM;
        else process.env.AIRFLOW__CORE__MULTI_TEAM = previous;
      }
    }
  });

  test(`${dialect} filters runs by DAG team when multi-team mode is disabled`, {
    skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL,
  }, async () => {
    const previous = process.env.AIRFLOW__CORE__MULTI_TEAM;
    process.env.AIRFLOW__CORE__MULTI_TEAM = 'false';
    const store = dialect === 'sqlite' ? createSqliteMetadataStore(':memory:')
      : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
    const suffix = randomUUID().replaceAll('-', '').slice(0, 12);
    const dagIds = ['first_' + suffix, 'second_' + suffix];
    try {
      const executor = new LocalExecutor({ metadataStore: store });
      for (const [index, dagId] of dagIds.entries()) {
        const dag = new DAG({ dagId, teamName: index === 0 ? 'data' : 'ops', tasks: [task('work', () => 1)] });
        await executor.run(dag, { runId: 'run', logicalDate: null });
      }
      const page = await store.listDagRunBatchRecords({ dagIds, teams: ['data'] });
      assert.deepEqual(page.items.map((item) => item.dagRun.dagId), [dagIds[0]]);
      assert.equal((await store.listDagRunBatchRecords({ dagIds, teams: ['missing'] })).totalEntries, 0);
    } finally {
      try { for (const dagId of dagIds) await store.deleteDagDefinition(dagId); }
      finally {
        await store.close();
        if (previous === undefined) delete process.env.AIRFLOW__CORE__MULTI_TEAM;
        else process.env.AIRFLOW__CORE__MULTI_TEAM = previous;
      }
    }
  });
}
