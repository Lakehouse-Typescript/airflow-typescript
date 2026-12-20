import assert from 'node:assert/strict';
import test from 'node:test';
import { createSqliteMetadataStore, DAG, task } from '../dist/index.js';
import { createManualDagRun } from '../dist/manual-dag-run-service.js';

test('the all-DAG run selector follows batch ordering and pagination', async () => {
  const store = createSqliteMetadataStore(':memory:');
  try {
    for (const dagId of ['alpha', 'beta']) {
      const dag = new DAG({ dagId, tasks: [task('work', () => 1)] });
      await store.saveDagDefinition(dag.toDefinition());
      for (const runId of ['first', 'second']) {
        await createManualDagRun(store, { dagId, runId, logicalDate: null, triggeredBy: 'cli' });
      }
    }
    for (const offset of [0, 1, 3, 4]) {
      const all = await store.listDagRunRecords('~', { limit: 2, offset });
      const batch = await store.listDagRunBatchRecords({ pageLimit: 2, pageOffset: offset, orderBy: 'id' });
      assert.deepEqual(all, batch);
      assert.equal(all.totalEntries, 4);
    }
    const scoped = await store.listDagRunRecords('alpha', { limit: 10 });
    assert.equal(scoped.totalEntries, 2);
    assert.ok(scoped.items.every((record) => record.dagRun.dagId === 'alpha'));
  } finally {
    await store.close();
  }
});
