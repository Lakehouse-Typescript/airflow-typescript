import assert from 'node:assert/strict';
import test from 'node:test';
import { createSqliteMetadataStore, DAG, LocalExecutor, task } from '../dist/index.js';

test('task state retention and cleanup honor configured bounds', async () => {
  const retention = 'AIRFLOW__STATE_STORE__DEFAULT_RETENTION_DAYS';
  const batch = 'AIRFLOW__STATE_STORE__STATE_CLEANUP_BATCH_SIZE';
  const previous = [process.env[retention], process.env[batch]];
  const store = createSqliteMetadataStore(':memory:');
  const now = new Date();
  const set = (key) => store.setTaskStateStoreEntry('retention', 'run', 'work', -1, key, 1, 'default', now);
  try {
    await new LocalExecutor({ metadataStore: store }).run(new DAG({ dagId: 'retention', tasks: [task('work', () => 1)] }),
      { runId: 'run' });
    for (const value of ['', '-1', '1.5', 'invalid']) {
      process.env[retention] = value;
      await assert.rejects(set('invalid'), /RETENTION_DAYS/);
    }
    process.env[retention] = '1000000000';
    await assert.rejects(set('overflow'), /supported timestamp range/);
    process.env[retention] = '0';
    assert.equal(await set('unlimited'), true);
    assert.equal((await store.getTaskStateStoreEntry('retention', 'run', 'work', -1, 'unlimited')).expiresAt, null);
    process.env[retention] = '2';
    assert.equal(await set('expires'), true);
    const entry = await store.getTaskStateStoreEntry('retention', 'run', 'work', -1, 'expires');
    assert.equal(entry.expiresAt.getTime(), now.getTime() + 2 * 86_400_000);
    for (const value of ['', '-1', '1.5', 'invalid']) {
      process.env[batch] = value;
      await assert.rejects(store.cleanupExpiredTaskStateStoreEntries(), /CLEANUP_BATCH_SIZE/);
    }
    process.env[batch] = '0';
    assert.equal(await store.cleanupExpiredTaskStateStoreEntries(now), 0);
    assert.equal(await store.cleanupExpiredTaskStateStoreEntries(new Date(now.getTime() + 3 * 86_400_000)), 1);
  } finally {
    for (const [index, key] of [retention, batch].entries()) {
      if (previous[index] === undefined) delete process.env[key]; else process.env[key] = previous[index];
    }
    await store.close();
  }
});
