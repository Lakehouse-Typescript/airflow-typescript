import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import { createPostgresMetadataStore, createSqliteMetadataStore, DAG, LocalExecutor, task } from '../dist/index.js';

for (const dialect of ['sqlite', 'postgres']) {
  test(`${dialect} task state entries respect mapping, retention and cleanup`, {
    skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL,
    timeout: 30_000,
  }, async () => {
    const batchKey = 'AIRFLOW__STATE_STORE__STATE_CLEANUP_BATCH_SIZE';
    const previous = process.env[batchKey];
    process.env[batchKey] = '1';
    const store = dialect === 'sqlite' ? createSqliteMetadataStore(':memory:')
      : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
    const dagId = 'state_entries_' + randomUUID();
    const source = task('source', () => [1, 2, 3]);
    const mapped = task('mapped', (_, args) => args.value).expand({ value: source.output });
    try {
      await new LocalExecutor({ metadataStore: store }).run(new DAG({ dagId, tasks: [source, mapped] }), { runId: 'run' });
      const prefix = [dagId, 'run', 'mapped'];
      const set = (index, key, value, expiry = null) => store.setTaskStateStoreEntry(...prefix, index, key, value, expiry);
      assert.equal(await set(0, 'checkpoint', { offset: 1 }), true);
      assert.equal(await set(1, 'checkpoint', { offset: 2 }), true);
      assert.equal(await set(2, 'other', false, '2000-01-01T00:00:00Z'), true);
      assert.equal(await set(0, 'expired', 1, '2000-01-01T00:00:00Z'), true);
      assert.equal(await set(99, 'absent', 1), false);
      assert.equal(await store.hasTaskStateStoreEntry(...prefix, 0, 'checkpoint'), true);
      assert.equal(await store.hasTaskStateStoreEntry(...prefix, 2, 'other'), false);
      assert.equal(await store.getTaskStateStoreEntry(...prefix, 2, 'other'), null);
      assert.equal(await store.updateTaskStateStoreEntry(...prefix, 0, 'checkpoint', { offset: 3 }), true);
      assert.equal(await store.updateTaskStateStoreEntry(...prefix, 2, 'other', true), false);
      assert.deepEqual((await store.getTaskStateStoreEntry(...prefix, 0, 'checkpoint')).value, { offset: 3 });
      const page = await store.listTaskStateStoreEntries(...prefix, null, { limit: 1, offset: 1 });
      assert.equal(page.totalEntries, 2);
      assert.equal(page.items[0].key, 'checkpoint');
      assert.equal((await store.listTaskStateStoreEntries(...prefix, 0)).totalEntries, 1);
      assert.equal((await store.listExpiredTaskStateStoreEntries()).length, 2);
      assert.equal(await store.cleanupExpiredTaskStateStoreEntries(), 2);
      assert.equal(await store.deleteTaskStateStoreEntry(...prefix, 0, 'checkpoint'), true);
      assert.equal(await store.deleteTaskStateStoreEntry(...prefix, 0, 'checkpoint'), false);
      await store.clearTaskStateStore(...prefix, null);
      assert.equal((await store.listTaskStateStoreEntries(...prefix, null)).totalEntries, 0);
      await assert.rejects(set(0, 'invalid', 1, 'invalid'), /timestamp/);
      await assert.rejects(store.getTaskStateStoreEntry(...prefix, -2, 'key'), RangeError);
      await assert.rejects(store.cleanupExpiredTaskStateStoreEntries(new Date(NaN)), TypeError);
    } finally {
      if (previous === undefined) delete process.env[batchKey]; else process.env[batchKey] = previous;
      try { await store.deleteDagDefinition(dagId); } finally { await store.close(); }
    }
  });
}
