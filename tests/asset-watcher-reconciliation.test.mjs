import assert from 'node:assert/strict';
import test from 'node:test';
import { asset, AssetWatcher, createSqliteMetadataStore, eventTrigger } from '../dist/index.js';

test('watcher reconciliation preserves metadata-only leases and resets changed triggers', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const definition = (version, extra = {}) => asset('test://orders', {
    name: 'orders', extra, watchers: [new AssetWatcher('watch', eventTrigger('poll', { version }))],
  }).toDefinition();
  const now = new Date();
  try {
    await assert.rejects(store.syncAssetWatcherDefinitions([], new Date(NaN)), /valid Date/);
    await store.registerAssets([definition(1)]);
    await store.syncAssetWatcherDefinitions([definition(1)]);
    const [watcher] = await store.listAssetWatchersForExecution();
    const id = watcher.watcherId;
    assert.ok(await store.claimAssetWatcherForExecution(id, 'owner', now, new Date(+now + 60_000)));
    await store.setWatcherAssetStateStoreEntry(id, 'owner', 'cursor', { offset: 2 });
    assert.equal(await store.hasWatcherAssetStateStoreEntry(id, 'owner', 'cursor'), true);
    assert.deepEqual((await store.getAssetStateStoreEntryByUri('test://orders', 'cursor')).value, { offset: 2 });
    await store.deleteWatcherAssetStateStoreEntry(id, 'owner', 'cursor');
    assert.equal(await store.hasWatcherAssetStateStoreEntry(id, 'owner', 'cursor'), false);
    await store.setWatcherAssetStateStoreEntry(id, 'owner', 'cursor', 3);
    await store.clearWatcherAssetStateStore(id, 'owner');
    assert.equal(await store.getWatcherAssetStateStoreEntry(id, 'owner', 'cursor'), null);

    await store.syncAssetWatcherDefinitions([definition(1, { region: 'eu' })]);
    const row = () => store.db.selectFrom('asset_watchers').selectAll().where('watcher_id', '=', id).executeTakeFirstOrThrow();
    assert.equal((await row()).state, 'running');
    assert.equal((await row()).lease_owner, 'owner');
    await assert.rejects(store.syncAssetWatcherDefinitions([definition(1), definition(2)]), /different trigger/);
    assert.equal((await row()).lease_owner, 'owner');
    await store.syncAssetWatcherDefinitions([definition(2, { region: 'eu' })]);
    assert.equal((await row()).state, 'waiting');
    assert.equal((await row()).lease_owner, null);
    await assert.rejects(store.hasWatcherAssetStateStoreEntry(id, 'owner', 'cursor'), /lease is no longer active/);
    await assert.rejects(store.deleteWatcherAssetStateStoreEntry(id, 'owner', 'cursor'), /lease is no longer active/);
    await store.syncAssetWatcherDefinitions([]);
    assert.deepEqual(await store.listAssetWatchersForExecution(), []);
  } finally { await store.close(); }
});
