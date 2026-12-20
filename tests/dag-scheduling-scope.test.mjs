import assert from 'node:assert/strict';
import test from 'node:test';
import { createSqliteMetadataStore, DAG, task } from '../dist/index.js';

test('bulk scheduling respects team visibility, stale DAGs and tag matching', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const version = 'a'.repeat(64);
  const setting = 'AIRFLOW__CORE__MULTI_TEAM';
  const previous = process.env[setting];
  process.env[setting] = 'true';
  try {
    await store.syncTeams(['finance', 'ops']);
    for (const [dagId, teamName, tags] of [
      ['alpha', 'finance', ['daily', 'finance']], ['beta', 'ops', ['daily', 'finance']],
      ['gamma', null, ['daily']], ['stale', 'finance', ['daily', 'finance']],
    ]) {
      const dag = new DAG({ dagId, tags, isPausedUponCreation: false, tasks: [task('work', () => 1)] });
      if (teamName === null) {
        await store.saveDagDefinition(dag.toDefinition());
      } else {
        const bundleName = 'bundle_' + dagId;
        await store.saveDagDefinition(dag.toDefinition(), new Date(), {
          root: '/virtual/' + bundleName, file: '/virtual/' + bundleName + '/dag.ts', bundleName, bundleVersion: version,
        }, { bundleName, bundleVersion: version, archive: 'archive', teamName });
      }
    }
    await store.db.updateTable('dags').set({ is_stale: 1 }).where('dag_id', '=', 'stale').execute();
    const filter = { dagIdPattern: '~', visibleTeams: ['finance'], tags: ['daily', 'finance'], tagsMatchMode: 'all' };
    const changed = await store.setDagSchedulingStateForFilter('draining', { ...filter, limit: 1 });
    assert.equal(changed.totalEntries, 1);
    assert.equal(changed.items[0].definition.dagId, 'alpha');
    assert.equal((await store.getDagDefinitionRecord('beta')).schedulingState, 'active');
    assert.equal((await store.getDagDefinitionRecord('gamma')).schedulingState, 'active');
    const shared = await store.setDagSchedulingStateForFilter('paused', {
      dagIdPattern: '~', visibleTeams: [], tags: ['daily', 'finance'], tagsMatchMode: 'any',
    });
    assert.deepEqual(shared.items.map((row) => row.definition.dagId), ['gamma']);
    const stale = await store.setDagSchedulingStateForFilter('paused', {
      dagIdPrefixPattern: 'stale', visibleTeams: ['finance'], excludeStale: false,
    });
    assert.equal(stale.totalEntries, 1);
    assert.equal((await store.setDagSchedulingStateForFilter('active', { dagIdPattern: '~', paused: true,
      visibleTeams: ['finance'] })).totalEntries, 1);
    await assert.rejects(store.setDagSchedulingStateForFilter('invalid', filter), /scheduling state/);
    await assert.rejects(store.setDagSchedulingStateForFilter('active', { ...filter, tags: [1] }), /strings/);
    await assert.rejects(store.setDagSchedulingStateForFilter('active', { ...filter, tagsMatchMode: 'none' }), /tags_match_mode/);
    assert.equal((await store.setDagSchedulingStateForFilter('active', {})).totalEntries, 0);
  } finally {
    if (previous === undefined) delete process.env[setting];
    else process.env[setting] = previous;
    await store.close();
  }
});
