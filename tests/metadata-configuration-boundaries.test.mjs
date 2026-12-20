import assert from 'node:assert/strict';
import test from 'node:test';
import { asset, createSqliteMetadataStore, DAG, task } from '../dist/index.js';

test('connection and pool changes validate before writing', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const connection = { connectionId: 'warehouse', connType: 'postgres' };
  const pool = { poolName: 'warehouse', slots: 2, description: null, includeDeferred: false };
  try {
    await store.createConnection(connection);
    await store.tryCreatePool(pool);
    for (const [change, message] of [
      [{ connType: 42 }, /connection (?:type|connType)/i],
      ...['description', 'host', 'login', 'schema', 'password'].map((key) => [{ [key]: 42 }, new RegExp(key, 'i')]),
      [{ port: 2 ** 31 }, /32-bit integer/], [{ extra: [] }, /extra.*object/],
      [{ teamName: 'x'.repeat(51) }, /team name/],
    ]) {
      await assert.rejects(store.createConnection({ ...connection, ...change }), message);
      await assert.rejects(store.updateConnection(connection.connectionId, change), message);
    }
    await assert.rejects(store.createConnection({ ...connection, connectionId: 'bad id' }), /connection ID/i);
    for (const [change, message] of [
      [{ slots: -2 }, /pool slots/i], [{ description: 42 }, /pool description/i],
      [{ includeDeferred: null }, /includeDeferred/i],
    ]) {
      await assert.rejects(store.tryCreatePool({ ...pool, ...change }), message);
      await assert.rejects(store.updatePool(pool.poolName, change), message);
    }
    await assert.rejects(store.tryCreatePool({ ...pool, poolName: ' ' }), /pool name/i);
    await assert.rejects(store.updatePool('', {}), /pool name/i);
    assert.equal((await store.getConnection(connection.connectionId)).connType, 'postgres');
    const saved = await store.getPool(pool.poolName);
    assert.equal(saved.slots, 2);
    assert.equal(saved.includeDeferred, false);
  } finally { await store.close(); }
});

test('asset and state store writes reject invalid ownership and payload metadata', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const data = asset('test://configuration');
  const scope = { dagId: 'dag', runId: 'run', taskId: 'task', mapIndex: -1, tryNumber: 1 };
  try {
    await assert.rejects(store.getAssetStateStoreEntry(0, 'key'), /asset ID/i);
    await assert.rejects(store.getWatcherAssetStateStoreEntry('watcher', 'owner', 'key', new Date(NaN)), /watcher state-store time/i);
    await assert.rejects(store.hasWatcherAssetStateStoreEntry('watcher', 'owner', 'key'), /lease is no longer active/i);
    await assert.rejects(store.updateTaskStateStoreEntry('dag', 'run', 'task', -2, 'key', 1), /map index/i);
    await assert.rejects(store.saveXComs([{ ...scope, key: 'key', value: 1, createdAt: new Date(), isDagResult: 'yes' }]), /DAG result metadata/i);
    await assert.rejects(store.createAssetEvent({ asset: data, aliases: 'alias' }), /aliases must be an array/i);
    await assert.rejects(store.createAssetEvent({ asset: data, aliases: [''] }), /alias name/i);
    assert.equal((await store.listAssetEventRecords()).totalEntries, 0);
  } finally { await store.close(); }
});

test('scheduling and workload entry points reject inconsistent requests', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const dag = new DAG({ dagId: 'manual', tasks: [task('work', () => 1)] });
  const upload = { uploadId: '00000000-0000-4000-8000-000000000001', chunkCount: 1, payloadSha256: 'bad' };
  try {
    await assert.rejects(store.previewBackfill('', [], 'none'), /backfill DAG ID/i);
    await assert.rejects(store.previewBackfill('dag', [], 'unknown'), /reprocessBehavior/i);
    await assert.rejects(store.reconcileBackfillStates(new Date(NaN)), /reconciliation time/i);
    await assert.rejects(store.getTimeScheduleCursor(dag.toDefinition(), new Date()), /periodic timetable/i);
    await assert.rejects(store.createDagRun({}, {}, {}, null, { token: '', expiresAt: new Date(Date.now() + 60000) }), /execution lease/i);
    await assert.rejects(store.tryCreateAssetTriggeredDagRun({ runType: 'manual', logicalDate: null,
      dataIntervalStart: null, dataIntervalEnd: null }, {}, {}, 1, []), /asset events and no time interval/i);
    await assert.rejects(store.deferTaskInstance({ state: 'awaiting_input' }, { state: 'awaiting_input' },
      { type: 'example', args: {} }, null, { requestIndex: 1, request: {} }), /HITL request data/i);
    await assert.rejects(store.finishTaskWorkload('work', 'worker', 'cancelled', 'unexpected'), /empty result payload/i);
    await assert.rejects(store.finishTaskWorkload('work', 'worker', 'cancelled', '', new Date(), upload), /cannot have a result upload/i);
    await assert.rejects(store.finishTaskWorkload('work', 'worker', 'succeeded', 'inline', new Date(), upload), /cannot include an inline payload/i);
    await assert.rejects(store.finishTaskWorkload('work', 'worker', 'succeeded', null, new Date(), upload), /checksum/i);
    await assert.rejects(store.listTaskTriggersForExecution(new Date(), -1), /limit/i);
    await assert.rejects(store.listDagDefinitions({ offset: -1 }), /offset/i);
  } finally { await store.close(); }
});
