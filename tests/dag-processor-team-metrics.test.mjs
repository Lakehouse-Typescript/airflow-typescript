import assert from 'node:assert/strict';
import test from 'node:test';
import { createSqliteMetadataStore, DAG, DagProcessorService, task } from '../dist/index.js';

test('DAG publication tags metrics with the bundle team and tolerates a lookup failure', async () => {
  const previous = process.env.AIRFLOW__CORE__MULTI_TEAM;
  process.env.AIRFLOW__CORE__MULTI_TEAM = 'true';
  try {
    for (const lookupFails of [false, true]) {
      const store = createSqliteMetadataStore(':memory:');
      const calls = [];
      const metrics = Object.fromEntries(['increment', 'decrement', 'gauge', 'timing', 'close']
        .map((method) => [method, (...args) => calls.push([method, ...args])]));
      const dag = new DAG({ dagId: 'team_metrics', tasks: [task('work', () => 1)] });
      const bundle = { bundleName: 'team_bundle', bundleVersion: 'a'.repeat(64), archive: 'archive', teamName: 'analytics' };
      const lookup = store.getDagBundle;
      const processor = new DagProcessorService({
        metadataStore: store, metrics,
        dagSource: { bundleName: bundle.bundleName, async load() {
          return { sourceRoot: '/virtual', filePaths: ['/virtual/dag.mjs'], bundle,
            dags: [{ dag, sourceFile: '/virtual/dag.mjs', parsedAt: new Date('2026-01-01T00:00:00Z') }] };
        } },
      });
      try {
        await store.createTeam('analytics');
        if (lookupFails) store.getDagBundle = async () => { throw new Error('Bundle lookup unavailable'); };
        await processor.runOnce();
        assert.ok(await store.getDagDefinitionRecord(dag.dagId));
        const published = calls.find(([, name]) => name === 'dag_processor.dags_published');
        const duration = calls.find(([, name]) => name === 'dag_processor.loop_duration');
        assert.deepEqual(published[3], {
          component: 'dag_processor', dag_id: dag.dagId, ...(lookupFails ? {} : { team_name: 'analytics' }),
        });
        assert.deepEqual(duration[3], {
          component: 'dag_processor', ...(lookupFails ? {} : { team_name: 'analytics' }),
        });
      } finally {
        store.getDagBundle = lookup;
        await processor.stop();
        await store.close();
      }
    }
  } finally {
    if (previous === undefined) delete process.env.AIRFLOW__CORE__MULTI_TEAM;
    else process.env.AIRFLOW__CORE__MULTI_TEAM = previous;
  }
});
