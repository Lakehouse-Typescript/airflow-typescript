import assert from 'node:assert/strict';
import test from 'node:test';
import { asset, createSqliteMetadataStore, DAG, LocalExecutor, task } from '../dist/index.js';

test('asset state writes validate writers, limits and task ownership', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const limit = 'AIRFLOW__STATE_STORE__MAX_VALUE_STORAGE_BYTES';
  const previous = process.env[limit];
  const output = asset('test://state/orders');
  const scope = { dagId: 'state_writer', runId: 'run', taskId: 'work', mapIndex: -1 };
  try {
    delete process.env[limit];
    await store.createAssetEvent({ asset: output });
    const { assetId } = await store.getAssetRecordByUri(output.uri);
    const dag = new DAG({ dagId: scope.dagId, tasks: [task('work', () => 1)] });
    await new LocalExecutor({ metadataStore: store }).run(dag, { runId: scope.runId });
    assert.equal(await store.setAssetStateStoreEntry(assetId, 'checkpoint', 1), true);
    assert.equal((await store.getAssetStateStoreEntry(assetId, 'checkpoint')).lastUpdatedBy.kind, 'api');
    assert.equal(await store.setTaskAssetStateStoreEntry(scope, output.uri, 'checkpoint', { offset: 2 }), true);
    const state = await store.getAssetStateStoreEntryByUri(output.uri, 'checkpoint');
    assert.deepEqual(state.value, { offset: 2 });
    assert.equal(state.lastUpdatedBy.kind, 'task');
    assert.equal(state.lastUpdatedBy.dagId, scope.dagId);
    assert.equal(state.lastUpdatedBy.tryNumber, 1);
    assert.ok(state.lastUpdatedBy.taskInstanceId);
    assert.equal(await store.setAssetStateStoreEntry(assetId + 1000, 'key', 1), false);
    assert.equal(await store.setTaskAssetStateStoreEntry(scope, 'test://missing', 'key', 1), false);
    assert.equal(await store.setTaskAssetStateStoreEntry({ ...scope, taskId: 'missing' }, output.uri, 'key', 1), false);
    assert.equal(await store.deleteTaskAssetStateStoreEntry(scope, 'test://missing', 'key'), false);
    assert.equal(await store.clearTaskAssetStateStore(scope, 'test://missing'), false);
    assert.equal(await store.deleteTaskAssetStateStoreEntry(scope, output.uri, 'checkpoint'), true);
    assert.equal(await store.hasAssetStateStoreEntry(assetId, 'checkpoint'), false);

    const writer = { kind: 'task', ...scope };
    for (const [invalid, error] of [
      [{ kind: 'unknown' }, /writer kind/], [{ ...writer, dagId: '' }, /DAG ID/],
      [{ ...writer, runId: '' }, /run ID/], [{ ...writer, taskId: '' }, /task ID/],
      [{ ...writer, mapIndex: -2 }, /map index/], [{ ...writer, tryNumber: -1 }, /try number/],
    ]) await assert.rejects(store.setAssetStateStoreEntry(assetId, 'key', 1, invalid), error);
    await assert.rejects(store.setAssetStateStoreEntry(assetId, 'key', 1, writer, new Date(NaN)), /valid Date/);
    await assert.rejects(store.setTaskAssetStateStoreEntry({ ...scope, mapIndex: -2 }, output.uri, 'key', 1), /map index/);
    await assert.rejects(store.setTaskAssetStateStoreEntry(scope, output.uri, 'key', 1, new Date(NaN)), /valid Date/);
    for (const invalid of ['', '-1', '1.5', 'invalid']) {
      process.env[limit] = invalid;
      await assert.rejects(store.setAssetStateStoreEntry(assetId, 'key', 1), /non-negative whole number/);
    }
    process.env[limit] = '3';
    await assert.rejects(store.setAssetStateStoreEntry(assetId, 'key', 'éé'), /exceeds/);
    process.env[limit] = '0';
    assert.equal(await store.setAssetStateStoreEntry(assetId, 'key', 'éé'), true);
  } finally {
    if (previous === undefined) delete process.env[limit]; else process.env[limit] = previous;
    await store.close();
  }
});

test('asset events validate source ownership and preserve existing identities', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const key = 'AIRFLOW__CORE__MULTI_TEAM';
  const previous = process.env[key];
  const first = asset('test://events/first');
  const second = asset('test://events/second');
  try {
    process.env[key] = 'true';
    await store.syncTeams(['finance']);
    await assert.rejects(store.createAssetEvent({ asset: first, timestamp: new Date(NaN) }), /valid Date/);
    await assert.rejects(store.createAssetEvent({ asset: first, eventId: '' }), /ID must not be empty/);
    await assert.rejects(store.createAssetEvent({ asset: first, sourceDagId: 'missing', sourceRunId: 'run',
      sourceTaskId: 'work', sourceMapIndex: -1 }), /source DAG was not found/);
    const event = await store.createAssetEvent({ asset: first, eventId: 'event', sourceTeamName: 'finance' });
    assert.equal(event.eventId, 'event');
    await assert.rejects(store.createAssetEvent({ asset: second, eventId: 'event' }), /could not be persisted/);
    assert.equal(await store.getAssetRecordByUri(second.uri), null);
  } finally {
    if (previous === undefined) delete process.env[key]; else process.env[key] = previous;
    await store.close();
  }
});
