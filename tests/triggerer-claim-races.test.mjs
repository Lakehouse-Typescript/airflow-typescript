import assert from 'node:assert/strict';
import { setTimeout as delay } from 'node:timers/promises';
import test from 'node:test';
import {
  asset, AssetWatcher, createSqliteMetadataStore, DAG, eventTrigger, LocalExecutor, task, TriggererService, TriggerRegistry,
} from '../dist/index.js';

async function until(check) {
  const deadline = Date.now() + 15_000;
  while (Date.now() < deadline) {
    if (await check()) return;
    await delay(10);
  }
  throw new Error('Triggerer did not reach the expected state.');
}

async function prepare(store, kind) {
  if (kind === 'task') {
    const dag = new DAG({ dagId: 'trigger_race', tasks: [task('work', ({ defer }) => defer({ type: 'example', args: {} }))] });
    await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
  } else {
    const source = asset('test://trigger-race', { watchers: [new AssetWatcher('watch', eventTrigger('example'))] });
    await store.registerAssets([source.toDefinition()]);
    await store.syncAssetWatcherDefinitions([source.toDefinition()]);
  }
}

function row(store, kind) {
  return store.db.selectFrom(kind === 'task' ? 'task_triggers' : 'asset_watchers').selectAll().executeTakeFirstOrThrow();
}

for (const kind of ['task', 'watcher']) {
  test(`stopping during a ${kind} claim releases the acquired lease`, { timeout: 30_000 }, async () => {
    const store = createSqliteMetadataStore(':memory:');
    const method = kind === 'task' ? 'claimTaskTriggerForExecution' : 'claimAssetWatcherForExecution';
    const claim = store[method];
    let claimed, release;
    const acquired = new Promise((resolve) => { claimed = resolve; });
    const gate = new Promise((resolve) => { release = resolve; });
    const triggerer = new TriggererService({ metadataStore: store, onError: (error) => { throw error; } });
    let running;
    try {
      await prepare(store, kind);
      store[method] = async function (...args) {
        const result = await claim.apply(this, args);
        claimed(result);
        await gate;
        return result;
      };
      running = triggerer.runOnce();
      assert.ok(await acquired);
      const stopping = triggerer.stop();
      release();
      await Promise.all([running, stopping]);
      const saved = await row(store, kind);
      assert.equal(saved.state, 'waiting');
      assert.equal(saved.lease_owner, null);
    } finally {
      release();
      await running?.catch(() => {});
      await triggerer.stop();
      store[method] = claim;
      await store.close();
    }
  });
}

for (const [kind, operation] of [['task', 'fireTaskTrigger'], ['watcher', 'fireAssetWatcherEvent'],
  ['watcher', 'finishAssetWatcherExecution']]) {
  test(`a ${kind} stops after its lease changes during ${operation}`, { timeout: 30_000 }, async () => {
    const store = createSqliteMetadataStore(':memory:');
    const registry = new TriggerRegistry().register('example', () => ({ run: async () => ({ done: true }) }))
      .registerEvent('example', () => ({ async *run() { yield { done: true }; } }));
    const triggerer = new TriggererService({ metadataStore: store, triggerRegistry: registry, maxConcurrency: 1 });
    const original = store[operation];
    let replaced = false;
    try {
      await prepare(store, kind);
      store[operation] = async function (id, owner, ...args) {
        const release = kind === 'task' ? this.releaseTaskTriggerExecution : this.releaseAssetWatcherExecution;
        const claim = kind === 'task' ? this.claimTaskTriggerForExecution : this.claimAssetWatcherForExecution;
        await release.call(this, id, owner);
        const now = new Date();
        assert.ok(await claim.call(this, id, 'replacement', now, new Date(+now + 60_000)));
        const result = await original.call(this, id, owner, ...args);
        assert.equal(result, false);
        replaced = true;
        return result;
      };
      await triggerer.runOnce();
      await until(() => replaced && triggerer.availableCapacity === 1);
      const saved = await row(store, kind);
      assert.equal(saved.state, 'running');
      assert.equal(saved.lease_owner, 'replacement');
      if (kind === 'task') assert.equal(saved.event_json, null);
    } finally {
      store[operation] = original;
      await triggerer.stop();
      await store.close();
    }
  });
}

for (const kind of ['task', 'watcher']) {
  test(`stopping during a ${kind} claim leaves later work waiting`, { timeout: 15_000 }, async () => {
    const store = createSqliteMetadataStore(':memory:');
    const method = kind === 'task' ? 'claimTaskTriggerForExecution' : 'claimAssetWatcherForExecution';
    const claim = store[method].bind(store);
    let acquired, release, claims = 0, running;
    const claimed = new Promise(resolve => { acquired = resolve; });
    const gate = new Promise(resolve => { release = resolve; });
    const triggerer = new TriggererService({ metadataStore: store, maxConcurrency: 3, pollAsyncDeadlineCallbacks: false });
    store[method] = async (...args) => {
      const result = await claim(...args);
      claims++;
      acquired(result);
      await gate;
      return result;
    };
    try {
      if (kind === 'task') {
        const dag = new DAG({ dagId: 'two_triggers', tasks: ['first', 'second'].map(id =>
          task(id, ({ defer }) => defer({ type: 'example', args: {} }))) });
        await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
      } else {
        const sources = ['first', 'second'].map(id =>
          asset('test://' + id, { watchers: [new AssetWatcher(id, eventTrigger('example'))] }));
        const definitions = sources.map(source => source.toDefinition());
        await store.registerAssets(definitions);
        await store.syncAssetWatcherDefinitions(definitions);
      }
      running = triggerer.runOnce();
      assert.ok(await claimed);
      const stopping = triggerer.stop();
      release();
      await Promise.all([running, stopping]);
      assert.equal(claims, 1);
      const rows = await store.db.selectFrom(kind === 'task' ? 'task_triggers' : 'asset_watchers').selectAll().execute();
      assert.equal(rows.length, 2);
      assert.ok(rows.every(row => row.state === 'waiting' && row.lease_owner === null));
    } finally {
      release();
      await running?.catch(() => {});
      await triggerer.stop();
      await store.close();
    }
  });
}
