import assert from 'node:assert/strict';
import test from 'node:test';
import { createSqliteMetadataStore, DAG, externalTaskMarker, LocalExecutor, task } from '../dist/index.js';
import { applyTaskCliClear, planTaskCliClear, previewTaskCliClear } from '../dist/task-cli-clear.js';

test('CLI downstream clearing follows external markers into dependent DAGs', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const target = task('root', () => 1);
  const downstream = new DAG({ dagId: 'downstream', tasks: [target, task('child', () => 2).dependsOn(target)] });
  const source = new DAG({ dagId: 'source', tasks: [
    externalTaskMarker('marker', { externalDagId: 'downstream', externalTaskId: 'root' }),
  ] });
  const date = new Date('2026-01-01T00:00:00Z');
  const options = { dag: 'source', dagRegex: false, bundleNames: [], onlyFailed: false, onlyRunning: false,
    upstream: false, downstream: true };
  try {
    const executor = new LocalExecutor({ metadataStore: store });
    for (const dag of [downstream, source]) await executor.run(dag, { runId: 'run', logicalDate: date });
    const selected = await planTaskCliClear(store, options);
    const identities = (items) => items.map(({ instance }) => instance.dagId + '/' + instance.taskId).sort();
    assert.deepEqual(identities(selected), ['downstream/child', 'downstream/root', 'source/marker']);
    assert.deepEqual(identities(await previewTaskCliClear(store, selected, options)), identities(selected));
    assert.equal((await applyTaskCliClear(store, selected, options, false)).state, 'cleared');
    assert.equal((await store.getTaskInstance('downstream', 'run', 'child')).state, 'none');
  } finally { await store.close(); }
});
