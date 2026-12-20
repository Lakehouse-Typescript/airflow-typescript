import assert from 'node:assert/strict';
import test from 'node:test';
import { asset, assetAlias, createSqliteMetadataStore, DAG, task } from '../dist/index.js';

test('alias schedule changes remove orphaned queues and restore consumers', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const a = assetAlias('first'), b = assetAlias('second');
  const data = asset('test://source');
  const source = { root: '/virtual', file: '/virtual/consumer.ts' };
  const save = (schedule) => store.saveDagDefinition(new DAG({ dagId: 'consumer', schedule,
    isPausedUponCreation: false, tasks: [task('work', () => 1)] }).toDefinition(), new Date(), source);
  const queued = async () => (await store.listQueuedAssetEvents({ dagId: 'consumer' })).totalEntries;
  const refs = [{ type: 'asset_alias', name: 'first' }, { type: 'asset_alias', name: 'second' }];
  try {
    await save(a.or(b));
    await save(a.or(b));
    const first = await store.createAssetEvent({ asset: data, aliases: ['first'] });
    const second = await store.createAssetEvent({ asset: data, aliases: ['second'] });
    assert.equal(await queued(), 2);
    await save(b);
    assert.equal(await queued(), 1);
    assert.deepEqual((await store.listUnconsumedAssetEvents('consumer', refs)).map((event) => event.eventId), [second.eventId]);
    await store.syncDagSourceDefinitions('/virtual', [], []);
    assert.equal((await store.getDagDefinitionRecord('consumer')).isStale, true);
    await save(a.or(b));
    assert.equal((await store.getDagDefinitionRecord('consumer')).isStale, false);
    const third = await store.createAssetEvent({ asset: data, aliases: ['first'] });
    assert.ok((await store.listUnconsumedAssetEvents('consumer', refs)).some((event) => event.eventId === third.eventId));
    assert.notEqual(first.eventId, third.eventId);
  } finally { await store.close(); }
});
