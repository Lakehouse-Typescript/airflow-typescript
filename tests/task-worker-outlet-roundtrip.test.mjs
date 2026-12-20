import assert from 'node:assert/strict';
import test from 'node:test';
import { deserialize, serialize } from 'node:v8';
import { Asset, AssetAccessControl, AssetWatcher, eventTrigger } from '../dist/index.js';
import { applyTaskWorkerContextChanges, collectTaskWorkerContextChanges } from '../dist/executor/task-runner.js';

function context() {
  return {
    taskId: 'publish', mapIndex: -1, xcomValues: new Map(), templateVariables: {},
    outletEventExtras: new Map(), outletAliasEvents: new Map(), outletPartitionEvents: new Map(),
  };
}

test('worker context preserves asset definitions and outlet events across IPC', () => {
  const named = new Asset('test://orders', {
    name: 'orders', extra: { format: 'json' },
    watchers: [new AssetWatcher('poll', eventTrigger('poll', { interval: 5 }))],
    accessControl: { producerTeams: ['sales'], consumerTeams: ['analytics'], allowGlobal: false },
  });
  const unnamed = new Asset('test://archive');
  const source = context();
  const key = 'publish\0\0\0-1\0value';
  source.xcomValues.set(key, { count: 2 });
  source.xcomValues.set('other\0\0\0-1\0value', 'unrelated');
  source.templateVariables.date = '2026-12-17';
  source.outletEventExtras.set(named.uri, { rows: 2 });
  source.outletAliasEvents.set('latest', { asset: named, aliases: ['latest'], extra: { rows: 2 } });
  source.outletPartitionEvents.set('archive/one', {
    asset: unnamed, partitionKey: 'one', timestamp: new Date('2026-12-17T00:00:00Z'),
  });

  const changes = deserialize(serialize(collectTaskWorkerContextChanges(source)));
  const target = context();
  applyTaskWorkerContextChanges(target, changes);

  assert.deepEqual([...target.xcomValues], [[key, { count: 2 }]]);
  assert.deepEqual(target.templateVariables, source.templateVariables);
  assert.deepEqual(target.outletEventExtras, source.outletEventExtras);
  const restored = target.outletAliasEvents.get('latest').asset;
  assert.ok(restored instanceof Asset);
  assert.ok(restored.watchers[0] instanceof AssetWatcher);
  assert.ok(restored.accessControl instanceof AssetAccessControl);
  assert.deepEqual(restored.toDefinition(), named.toDefinition());
  const partition = target.outletPartitionEvents.get('archive/one');
  assert.deepEqual(partition.asset.toDefinition(), unnamed.toDefinition());
  assert.deepEqual(partition.timestamp, new Date('2026-12-17T00:00:00Z'));
  assert.equal(partition.partitionKey, 'one');
});

test('worker context rejects XCom entries from another task instance', () => {
  const target = context();
  const changes = collectTaskWorkerContextChanges(target);
  changes.xcomEntries.push(['other\0\0\0-1\0value', 1]);
  assert.throws(() => applyTaskWorkerContextChanges(target, changes), /another task instance/);
  assert.equal(target.xcomValues.size, 0);
});
