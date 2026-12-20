import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import { AirflowApiServer, asset, createPostgresMetadataStore, createSqliteMetadataStore, DAG, task, taskGroup } from '../dist/index.js';
import { getDagDefinitionWarnings } from '../dist/dag-warnings.js';

test('warning analysis terminates for incomplete or cyclic stored group ancestry', () => {
  let start, end, middle;
  const left = taskGroup('left', () => {
    start = task('start', () => 1);
    end = task('end', () => 2);
  });
  const right = taskGroup('right', () => { middle = task('middle', () => 3); });
  middle.dependsOn(start);
  end.dependsOn(middle);
  const definition = new DAG({ dagId: 'group_ancestry', tasks: [left, right] }).toDefinition();
  for (const parent of ['missing', 'self']) {
    const taskGroups = definition.taskGroups.map((group) => ({
      ...group, parentGroupId: parent === 'self' ? group.groupId : parent,
    }));
    const warnings = getDagDefinitionWarnings([{ ...definition, taskGroups }], new Set(['default_pool']));
    assert.ok(warnings.some((warning) => warning.warningType === 'task group cycle'));
  }
});

for (const dialect of ['sqlite', 'postgres']) {
  test(`${dialect} persists, filters and clears DAG definition warnings`, {
    skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL,
  }, async () => {
    const store = dialect === 'sqlite' ? createSqliteMetadataStore(':memory:')
      : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
    const suffix = randomUUID();
    const firstId = 'warnings_a_' + suffix, secondId = 'warnings_b_' + suffix;
    const poolA = 'pool_a_' + suffix, poolB = 'pool_b_' + suffix;
    const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
    let start, end;
    const left = taskGroup('left', () => {
      start = task('start', () => 1, { pool: poolA });
      end = task('end', () => 2, { pool: poolB });
    });
    let middle;
    const right = taskGroup('right', () => { middle = task('middle', () => 3); });
    middle.dependsOn(start);
    end.dependsOn(middle);
    const first = new DAG({ dagId: firstId, tasks: [left, right], schedule: asset('test://' + suffix + '/a', { name: suffix }) });
    const second = new DAG({ dagId: secondId, tasks: [task('work', () => 1)],
      schedule: asset('test://' + suffix + '/b', { name: suffix }) });
    try {
      await store.saveDagDefinition(first.toDefinition());
      await store.saveDagDefinition(second.toDefinition());
      const warnings = await store.listDagWarnings({ dagId: firstId, orderBy: ['-warning_type'] });
      assert.deepEqual(warnings.items.map((item) => item.warningType).sort(),
        ['asset conflict', 'non-existent pool', 'task group cycle']);
      assert.equal((await store.listDagWarnings({ dagId: secondId, warningType: 'asset conflict' })).totalEntries, 1);
      const response = await api.app.inject({ method: 'GET',
        url: '/api/v2/dagWarnings?dag_id=' + firstId + '&warning_type=non-existent%20pool',
        headers: { authorization: 'Bearer test' } });
      assert.equal(response.statusCode, 200, response.body);
      assert.equal(response.json().total_entries, 1);
      assert.match(response.json().dag_warnings[0].message, /pool_a_/);
      const pool = (poolName) => ({ poolName, slots: 2, description: null, includeDeferred: false });
      await store.tryCreatePool(pool(poolA));
      let missing = (await store.listDagWarnings({ dagId: firstId, warningType: 'non-existent pool' })).items[0];
      assert.match(missing.message, /pool_b_/);
      assert.doesNotMatch(missing.message, /pool_a_/);
      await store.tryCreatePool(pool(poolB));
      assert.equal((await store.listDagWarnings({ dagId: firstId, warningType: 'non-existent pool' })).totalEntries, 0);
      await store.saveDagDefinition(new DAG({ dagId: secondId, tasks: [task('work', () => 1)] }).toDefinition());
      assert.equal((await store.listDagWarnings({ dagId: firstId, warningType: 'asset conflict' })).totalEntries, 0);
      assert.equal((await store.listDagWarnings({ dagId: firstId, limit: 0 })).totalEntries, 1);
      await assert.rejects(store.listDagWarnings({ warningType: 'invalid' }), /warning_type/);
      await assert.rejects(store.listDagWarnings({ orderBy: ['unknown'] }), /order_by/);
    } finally {
      try {
        await store.deleteDagDefinition(firstId);
        await store.deleteDagDefinition(secondId);
        await store.deletePool(poolA);
        await store.deletePool(poolB);
      } finally { await api.close(); await store.close(); }
    }
  });
}
