import assert from 'node:assert/strict';
import test from 'node:test';
import { AirflowApiServer, asset, AssetWatcher, createSqliteMetadataStore, DAG, eventTrigger, task } from '../dist/index.js';

test('asset metadata joins aliases, watchers and queued events by URI', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
  const first = asset('test://first', { watchers: [new AssetWatcher('poll', eventTrigger('poll', {}))] });
  const second = asset('test://second', { watchers: [new AssetWatcher('poll', eventTrigger('poll', {}))] });
  const third = asset('test://third');
  const early = new Date('2026-01-01T00:00:00Z');
  const late = new Date('2026-01-02T00:00:00Z');
  try {
    const dag = new DAG({ dagId: 'consumer', schedule: first.or(second), isPausedUponCreation: false,
      tasks: [task('work', () => 1)] });
    await store.saveDagDefinition(dag.toDefinition());
    await store.registerAssets([first, second, third].map((item) => item.toDefinition()));
    await store.syncAssetWatcherDefinitions([first, second].map((item) => item.toDefinition()), early);
    const event = await store.createAssetEvent({ asset: first, aliases: ['orders', 'daily'], timestamp: early });
    await store.createAssetEvent({ asset: second, aliases: ['orders'], timestamp: late });

    assert.deepEqual([...await store.listAssetAliasesForAssetUris([])], []);
    const aliases = await store.listAssetAliasesForAssetUris([first.uri, second.uri, first.uri, third.uri]);
    assert.deepEqual(aliases.get(first.uri).map((item) => item.name).sort(), ['daily', 'orders']);
    assert.deepEqual(aliases.get(second.uri).map((item) => item.name), ['orders']);
    assert.equal(aliases.has(third.uri), false);
    const page = await store.listAssetAliases({ namePrefixPattern: 'o', orderBy: ['-name'] });
    assert.deepEqual(page.items.map((item) => item.name), ['orders']);
    for (const options of [{ namePattern: 1 }, { namePrefixPattern: 'x'.repeat(2001) },
      { orderBy: [] }, { orderBy: ['unknown'] }]) {
      await assert.rejects(store.listAssetAliases(options), /patterns|order_by/);
    }

    assert.equal((await store.getAssetResponseMetadataForUris([])).size, 0);
    const metadata = await store.getAssetResponseMetadataForUris([first.uri, second.uri, third.uri, first.uri]);
    assert.equal(metadata.get(first.uri).lastEvent.timestamp.toISOString(), early.toISOString());
    assert.equal(metadata.get(second.uri).lastEvent.timestamp.toISOString(), late.toISOString());
    assert.equal(metadata.get(third.uri).lastEvent, null);
    assert.equal(metadata.get(first.uri).watchers[0].name, 'poll');
    assert.equal(metadata.get(second.uri).watchers[0].name, 'poll');
    assert.notEqual(metadata.get(first.uri).watchers[0].triggerId, metadata.get(second.uri).watchers[0].triggerId);

    const firstId = (await store.getAssetRecordByUri(first.uri)).assetId;
    const response = await api.app.inject({ method: 'GET', url: '/api/v2/assets/' + firstId,
      headers: { authorization: 'Bearer test' } });
    assert.equal(response.statusCode, 200, response.body);
    const serialized = response.json();
    assert.equal(serialized.watchers[0].name, 'poll');
    assert.equal(serialized.watchers[0].trigger_id, metadata.get(first.uri).watchers[0].triggerId);
    assert.equal(serialized.last_asset_event.timestamp, early.toISOString());
    assert.deepEqual(serialized.aliases.map((alias) => alias.name).sort(), ['daily', 'orders']);

    const assetId = firstId;
    assert.equal((await store.listQueuedAssetEvents({ assetId, dagId: dag.dagId, before: late })).totalEntries, 1);
    assert.equal(await store.getQueuedAssetEvent(dag.dagId, assetId, early), null);
    assert.equal(await store.deleteQueuedAssetEvents({ assetId, dagId: dag.dagId, before: late }), 1);
    assert.equal(await store.deleteQueuedAssetEvents({ assetId, before: late }), 0);
    assert.equal((await store.listQueuedAssetEvents({ dagId: dag.dagId })).totalEntries, 1);
    assert.ok(event.eventId);
    await assert.rejects(store.listQueuedAssetEvents({ before: new Date(NaN) }), /cutoff/);
    await assert.rejects(store.deleteQueuedAssetEvents({ before: new Date(NaN) }), /cutoff/);
  } finally { await api.close(); await store.close(); }
});

test('unregistered DAG lookup preserves input order across batches', async () => {
  const store = createSqliteMetadataStore(':memory:');
  try {
    await store.saveDagDefinition(new DAG({ dagId: 'registered', tasks: [task('work', () => 1)] }).toDefinition());
    const ids = [...Array.from({ length: 501 }, (_, index) => 'missing_' + index), 'registered', 'missing_0'];
    assert.deepEqual(await store.listUnregisteredDagIds(ids), ids.slice(0, 501));
    await assert.rejects(store.listUnregisteredDagIds([null]), /array of strings/);
  } finally { await store.close(); }
});
