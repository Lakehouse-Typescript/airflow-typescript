import assert from 'node:assert/strict';
import Database from 'better-sqlite3';
import { Kysely, SqliteAdapter, SqliteDialect } from 'kysely';
import test from 'node:test';
import { DAG, LocalExecutor, MetadataStore, task } from '../dist/index.js';

test('a supplied SQLite dialect visits task summaries and propagates visitor errors', async () => {
  class TransactionalAdapter extends SqliteAdapter {
    get supportsTransactionalDdl() { return true; }
  }
  class TransactionalDialect extends SqliteDialect {
    createAdapter() { return new TransactionalAdapter(); }
  }
  const database = new Database(':memory:');
  const store = new MetadataStore(new Kysely({ dialect: new TransactionalDialect({ database }) }));
  const dag = new DAG({ dagId: 'custom_sqlite', tasks: [task('first', () => 1), task('second', () => 2)] });
  try {
    await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    const selection = { dagIds: [dag.dagId], dagRunIds: ['run'], queues: ['default'], executors: ['LocalExecutor'] };
    const visited = [];
    await store.visitTaskInstanceSummariesBatch(selection, (item) => visited.push(item.taskId));
    assert.deepEqual(visited.sort(), ['first', 'second']);
    const failure = new Error('Visitor stopped');
    await assert.rejects(store.visitTaskInstanceSummariesBatch(selection, () => { throw failure; }),
      (error) => error === failure);
    await store.visitTaskInstanceSummariesBatch({ ...selection, taskIds: [] }, () => assert.fail('Empty selection.'));
    assert.equal(await store.countTaskInstancesBatch(selection), 2);
  } finally { await store.close(); }
});
