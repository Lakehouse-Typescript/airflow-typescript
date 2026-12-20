import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import { asset, assetAlias, createPostgresMetadataStore, createSqliteMetadataStore, DAG, task } from '../dist/index.js';

for (const dialect of ['sqlite', 'postgres']) {
  test(`${dialect} filters team-owned metadata and nested asset dependencies`, {
    skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL,
  }, async () => {
    const previous = process.env.AIRFLOW__CORE__MULTI_TEAM;
    process.env.AIRFLOW__CORE__MULTI_TEAM = 'true';
    const store = dialect === 'sqlite' ? createSqliteMetadataStore(':memory:')
      : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
    const suffix = randomUUID().replaceAll('-', '').slice(0, 12);
    const teams = [`data_${suffix}`, `ops_${suffix}`];
    const dagPrefix = `dag_${suffix}_`;
    const tagPrefix = `tag_${suffix}_`;
    const connectionPrefix = `conn_${suffix}_`;
    const dagIds = ['global', 'data', 'ops'].map((name) => dagPrefix + name);
    const connections = ['global', 'data', 'ops'].map((name) => connectionPrefix + name);
    const bundles = [`bundle_data_${suffix}`, `bundle_ops_${suffix}`];
    const alias = assetAlias(`alias_${suffix}`);
    const orders = asset(`test://orders/${suffix}`, { name: `orders_${suffix}` });
    const version = 'a'.repeat(64);
    try {
      await store.syncTeams(teams);
      for (const [index, dagId] of dagIds.entries()) {
        const dag = new DAG({ dagId, tags: [tagPrefix + 'shared', tagPrefix + ['global', 'data', 'ops'][index]],
          ...(index === 1 ? { schedule: orders.or(alias.and(asset(`test://payments/${suffix}`))) } : {}),
          tasks: [task('work', () => 1)] });
        const bundleName = bundles[index - 1];
        const snapshot = index === 0 ? undefined : {
          bundleName, bundleVersion: version, archive: 'snapshot', teamName: teams[index - 1],
        };
        const source = index === 0 ? undefined : {
          root: '/virtual/' + bundleName, file: '/virtual/' + bundleName + '/dag.ts',
          bundleName, bundleVersion: version,
        };
        await store.saveDagDefinition(dag.toDefinition(), new Date(), source, snapshot);
        await store.createConnection({ connectionId: connections[index], connType: 'http', description: 'same',
          ...(index === 0 ? {} : { teamName: teams[index - 1] }) });
      }

      const tags = async (visibleTeams, descending) => (await store.listDagTags({
        visibleTeams, descending, tagNamePrefixPattern: tagPrefix,
      })).items;
      assert.deepEqual(await tags([], false), [tagPrefix + 'global', tagPrefix + 'shared']);
      assert.deepEqual(await tags([teams[0]], true), [tagPrefix + 'shared', tagPrefix + 'global', tagPrefix + 'data']);
      const list = async (visibleTeamNames, extra = {}) => (await store.listConnections({
        visibleTeamNames, connectionIdPrefixPattern: connectionPrefix, orderBy: ['description'], ...extra,
      }));
      assert.deepEqual((await list([])).items.map((item) => item.connectionId), [connections[0]]);
      const first = await list([teams[0], teams[1]], { limit: 2 });
      assert.equal(first.totalEntries, 3);
      assert.deepEqual(first.items.map((item) => item.connectionId), connections.slice(0, 2));
      assert.deepEqual((await list(teams, { offset: 2 })).items.map((item) => item.connectionId), [connections[2]]);

      const dependencies = async (assetDependency) => (await store.listDagDefinitions({
        dagIdPrefixPattern: dagPrefix, assetDependency,
      })).items.map((record) => record.definition.dagId);
      for (const dependency of [alias.name, orders.name.toUpperCase(), orders.uri, 'payments']) {
        assert.deepEqual(await dependencies(dependency), [dagIds[1]]);
      }
      assert.deepEqual(await dependencies('missing'), []);
    } finally {
      try {
        for (const id of connections) await store.deleteConnection(id);
        for (const id of dagIds) await store.deleteDagDefinition(id);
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
}
