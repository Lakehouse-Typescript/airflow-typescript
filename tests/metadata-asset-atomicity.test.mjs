import assert from 'node:assert/strict';
import test from 'node:test';
import { asset, createSqliteMetadataStore, DAG, LocalExecutor, task } from '../dist/index.js';

test('invalid outlet events roll back the task state and earlier events', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const dag = new DAG({ dagId: 'atomic_assets', tasks: [task('work', () => 1)] });
  try {
    const result = await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    const instance = result.taskInstances[0];
    const event = { type: 'task_instance_state', dagId: dag.dagId, runId: 'run', taskId: 'work',
      state: 'success', tryNumber: instance.tryNumber, timestamp: new Date(), error: null };
    const previousInstance = await store.getTaskInstance(dag.dagId, 'run', 'work');
    const previousEvents = await store.db.selectFrom('task_instance_events').selectAll().execute();
    for (const [invalid, message] of [
      [{ timestamp: new Date(NaN) }, /asset event timestamp/i],
      [{ eventId: '' }, /asset event ID/i],
      [{ eventId: 42 }, /asset event ID/i],
      [{ aliases: [''] }, /asset alias name/i],
    ]) {
      await assert.rejects(store.recordTaskInstanceState(instance, event, [
        { asset: asset('test://valid'), eventId: 'valid', aliases: ['valid-alias'] },
        { asset: asset('test://invalid'), ...invalid },
      ]), message);
      assert.deepEqual(await store.getTaskInstance(dag.dagId, 'run', 'work'), previousInstance);
      assert.deepEqual(await store.db.selectFrom('task_instance_events').selectAll().execute(), previousEvents);
      assert.equal((await store.listAssetEventRecords()).totalEntries, 0);
      assert.equal(await store.getAssetRecordByUri('test://valid'), null);
      assert.deepEqual(await store.db.selectFrom('asset_aliases').selectAll().execute(), []);
    }
    await store.recordTaskInstanceState(instance, event, [
      { asset: asset('test://valid'), eventId: 'valid', aliases: ['valid-alias'] },
    ]);
    assert.equal((await store.listAssetEventRecords()).totalEntries, 1);
  } finally {
    await store.close();
  }
});

test('registering an invalid alias rolls back the whole batch', async () => {
  const store = createSqliteMetadataStore(':memory:');
  try {
    for (const invalid of ['', ' '.repeat(2), 'x'.repeat(2001), null]) {
      await assert.rejects(store.registerAssetAliases(['valid', invalid]), /asset alias name/i);
      assert.deepEqual(await store.db.selectFrom('asset_aliases').selectAll().execute(), []);
    }
    await store.registerAssetAliases(['valid', 'valid']);
    assert.equal((await store.db.selectFrom('asset_aliases').selectAll().execute()).length, 1);
  } finally {
    await store.close();
  }
});
