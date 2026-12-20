import assert from 'node:assert/strict';
import { setTimeout as delay } from 'node:timers/promises';
import test from 'node:test';
import { asset, AssetWatcher, createSqliteMetadataStore, eventTrigger, TriggererService, TriggerRegistry } from '../dist/index.js';

test('asset watcher triggers persist and clear their own state', { timeout: 30_000 }, async () => {
  const store = createSqliteMetadataStore(':memory:');
  const errors = [];
  let finished;
  const registry = new TriggerRegistry().registerEvent('stateful', (_args, context) => ({
    async *run(_signal, logs) {
      assert.deepEqual(context.asset, { uri: 'test://stateful', name: 'orders' });
      const state = context.assetStateStore;
      assert.equal(await state.get('cursor'), null);
      assert.equal(await state.get('cursor', 0), 0);
      assert.equal(await state.has('cursor'), false);
      await state.set('cursor', { offset: 1 });
      assert.equal(await state.has('cursor'), true);
      assert.deepEqual(await state.get('cursor'), { offset: 1 });
      await state.delete('cursor');
      assert.equal(await state.has('cursor'), false);
      await state.set('temporary', 1);
      await state.clear();
      assert.equal(await state.has('temporary'), false);
      await state.set('cursor', { offset: 2 });
      assert.equal(await logs.write('Emitting orders'), true);
      finished = true;
      yield { batch: 2 };
    },
  }));
  const source = asset('test://stateful', { name: 'orders',
    watchers: [new AssetWatcher('watch', eventTrigger('stateful'))] });
  const triggerer = new TriggererService({ metadataStore: store, triggerRegistry: registry,
    onError: (error) => errors.push(error) });
  try {
    await store.registerAssets([source.toDefinition()]);
    await store.syncAssetWatcherDefinitions([source.toDefinition()]);
    await triggerer.runOnce();
    const deadline = Date.now() + 15_000;
    let events;
    do {
      if (errors.length) throw errors[0];
      events = await store.listAssetEventRecords(undefined, { limit: 10 });
      if (finished && events.totalEntries === 1) break;
      await delay(20);
    } while (Date.now() < deadline);
    assert.equal(events.totalEntries, 1);
    assert.deepEqual(events.items[0].extra, { from_trigger: true, payload: { batch: 2 } });
    assert.deepEqual((await store.getAssetStateStoreEntryByUri(source.uri, 'cursor')).value, { offset: 2 });
    assert.deepEqual(errors, []);
  } finally { await triggerer.stop(); await store.close(); }
});
