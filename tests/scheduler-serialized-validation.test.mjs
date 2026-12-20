import assert from 'node:assert/strict';
import test from 'node:test';
import { createSqliteMetadataStore, DAG, SchedulerService, task } from '../dist/index.js';

test('serialized scheduling isolates invalid definitions and clears stale cache entries', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const errors = [];
  const runner = { runsPinnedBundleCode: true, async run() { throw new Error('Unexpected task execution'); } };
  const scheduler = new SchedulerService({ metadataStore: store, useSerializedDagDefinitions: true,
    taskRunner: runner, onError: (error, dagId) => errors.push([dagId, error.message]) });
  const listDefinitions = store.listDagDefinitions;
  const bundle = { bundleName: 'bundle', bundleVersion: 'a'.repeat(64), archive: 'archive' };
  let hideValid = false;
  try {
    await store.saveDagBundleSnapshot(bundle);
    for (const dagId of ['valid', 'unsupported', 'broken', 'callbacks', 'unbundled']) {
      const work = task('work', () => 1, dagId === 'callbacks' ? { onSuccessCallback: () => {} } : {});
      const dag = new DAG({ dagId, tasks: [work] });
      const source = dagId === 'unbundled' ? undefined : {
        root: '/virtual', file: `/virtual/${dagId}.ts`, bundleName: bundle.bundleName, bundleVersion: bundle.bundleVersion,
      };
      await store.saveDagDefinition(dag.toDefinition(), new Date(), source);
    }
    store.listDagDefinitions = async function (...args) {
      const page = await listDefinitions.apply(this, args);
      return { ...page, items: page.items.map((record) => {
        const { definition } = record;
        if (definition.dagId === 'unsupported') return { ...record, definition: { ...definition, serializationVersion: 0 } };
        if (definition.dagId === 'broken') return { ...record, definition: { ...definition, tasks: [...definition.tasks, ...definition.tasks] } };
        if (definition.dagId === 'valid' && hideValid) return { ...record, isStale: true };
        return record;
      }) };
    };
    await scheduler.runOnce();
    assert.deepEqual(scheduler.dags.map((dag) => dag.dagId), ['valid']);
    assert.equal(errors.length, 4);
    assert.match(errors.find(([id]) => id === 'unsupported')[1], /current serialized/);
    assert.match(errors.find(([id]) => id === 'broken')[1], /duplicate task IDs/);
    assert.match(errors.find(([id]) => id === 'callbacks')[1], /pinned task callbacks/);
    assert.match(errors.find(([id]) => id === 'unbundled')[1], /no pinned source bundle/);
    await scheduler.runOnce();
    assert.equal(errors.length, 4);
    hideValid = true;
    await scheduler.runOnce();
    assert.deepEqual(scheduler.dags, []);
    hideValid = false;
    await scheduler.runOnce();
    assert.deepEqual(scheduler.dags.map((dag) => dag.dagId), ['valid']);
  } finally {
    store.listDagDefinitions = listDefinitions;
    await scheduler.stop();
    await store.close();
  }
});
