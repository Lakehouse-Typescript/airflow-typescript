import assert from 'node:assert/strict';
import { setTimeout as delay } from 'node:timers/promises';
import test from 'node:test';
import {
  asset, AssetWatcher, createSqliteMetadataStore, DAG, eventTrigger, LocalExecutor, task, TriggererService, TriggerRegistry,
} from '../dist/index.js';

function deferred() {
  let resolve;
  const promise = new Promise((done) => { resolve = done; });
  return { promise, resolve };
}

async function until(check) {
  const deadline = Date.now() + 15_000;
  while (!(await check())) {
    if (Date.now() > deadline) throw new Error('Triggerer did not reach the expected state.');
    await delay(10);
  }
}

for (const outcome of ['renewed', 'expired']) {
  test(`trigger leases handle ${outcome} renewal when reporting fails`, { timeout: 30_000 }, async () => {
    const store = createSqliteMetadataStore(':memory:');
    const gates = { task: deferred(), watcher: deferred() };
    const aborted = new Set();
    const renewals = { task: 0, watcher: 0 };
    const errors = [];
    const wait = async (kind, signal) => {
      const onAbort = () => { aborted.add(kind); gates[kind].resolve(); };
      if (signal.aborted) onAbort();
      else signal.addEventListener('abort', onAbort, { once: true });
      await gates[kind].promise;
    };
    const registry = new TriggerRegistry()
      .register('renewal', () => ({ async run(signal) { await wait('task', signal); return { done: true }; } }))
      .registerEvent('renewal', () => ({ async *run(signal) {
        await wait('watcher', signal);
        if (!signal.aborted) yield { done: true };
      } }));
    const triggerer = new TriggererService({ metadataStore: store, triggerRegistry: registry,
      leaseDurationMs: outcome === 'renewed' ? 6_000 : 1_000, onError(error) {
        errors.push(error.message);
        throw new Error('Reporting unavailable');
      } });
    const renewTask = store.renewTaskTriggerLease.bind(store);
    const renewWatcher = store.renewAssetWatcherLease.bind(store);
    for (const [kind, method, renew] of [
      ['task', 'renewTaskTriggerLease', renewTask], ['watcher', 'renewAssetWatcherLease', renewWatcher],
    ]) {
      store[method] = async (...args) => {
        renewals[kind]++;
        if (outcome === 'expired') {
          await gates[kind].promise;
          throw new Error(kind + ' renewal failed');
        }
        if (renewals[kind] === 1) throw new Error(kind + ' renewal failed');
        const result = await renew(...args);
        if (result) gates[kind].resolve();
        return result;
      };
    }
    try {
      const dag = new DAG({ dagId: 'renewal', tasks: [
        task('work', ({ defer }) => defer({ type: 'renewal', args: {} })),
      ] });
      await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
      const source = asset('test://renewal', { watchers: [new AssetWatcher('watch', eventTrigger('renewal'))] });
      await store.registerAssets([source.toDefinition()]);
      await store.syncAssetWatcherDefinitions([source.toDefinition()]);
      await triggerer.runOnce();
      await until(() => triggerer.availableCapacity === triggerer.maxConcurrency);
      await triggerer.stop();
      assert.deepEqual(errors.sort(), ['task renewal failed', 'watcher renewal failed']);
      assert.deepEqual(renewals, outcome === 'renewed' ? { task: 2, watcher: 2 } : { task: 1, watcher: 1 });
      const trigger = await store.db.selectFrom('task_triggers').selectAll().executeTakeFirstOrThrow();
      const watcher = await store.db.selectFrom('asset_watchers').selectAll().executeTakeFirstOrThrow();
      if (outcome === 'renewed') {
        assert.equal(trigger.state, 'fired');
        assert.equal(watcher.state, 'waiting');
        assert.equal((await store.listAssetEvents([source.uri])).length, 1);
      } else {
        assert.deepEqual([...aborted].sort(), ['task', 'watcher']);
        assert.equal(trigger.state, 'running');
        assert.equal(watcher.state, 'running');
        assert.deepEqual(await store.listAssetEvents([source.uri]), []);
      }
    } finally {
      gates.task.resolve();
      gates.watcher.resolve();
      await triggerer.stop();
      await store.close();
    }
  });
}

for (const kind of ['task', 'watcher']) {
  test(`a ${kind} stops without publishing after its lease is lost`, { timeout: 15_000 }, async () => {
    const store = createSqliteMetadataStore(':memory:');
    let aborted = false, renewals = 0;
    const waitForAbort = async (signal) => {
      await new Promise((resolve) => {
        const stop = () => { aborted = true; resolve(); };
        if (signal.aborted) stop();
        else signal.addEventListener('abort', stop, { once: true });
      });
    };
    const registry = new TriggerRegistry()
      .register('lost', () => ({ async run(signal) { await waitForAbort(signal); return { done: true }; } }))
      .registerEvent('lost', () => ({ async *run(signal) { await waitForAbort(signal); yield { done: true }; } }));
    const triggerer = new TriggererService({ metadataStore: store, triggerRegistry: registry,
      leaseDurationMs: 1200, onError: assert.fail });
    const method = kind === 'task' ? 'renewTaskTriggerLease' : 'renewAssetWatcherLease';
    store[method] = async () => { renewals++; return false; };
    try {
      if (kind === 'task') {
        const dag = new DAG({ dagId: 'lost_trigger', tasks: [task('work', ({ defer }) => defer({ type: 'lost', args: {} }))] });
        await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
      } else {
        const source = asset('test://lost_watcher', { watchers: [new AssetWatcher('watch', eventTrigger('lost'))] });
        await store.registerAssets([source.toDefinition()]);
        await store.syncAssetWatcherDefinitions([source.toDefinition()]);
      }
      await triggerer.runOnce();
      await until(() => aborted && triggerer.availableCapacity === triggerer.maxConcurrency);
      assert.equal(renewals, 1);
      const row = await store.db.selectFrom(kind === 'task' ? 'task_triggers' : 'asset_watchers')
        .selectAll().executeTakeFirstOrThrow();
      assert.equal(row.state, 'running');
      if (kind === 'task') assert.equal(row.event_json, null);
      else assert.deepEqual(await store.listAssetEvents(['test://lost_watcher']), []);
    } finally { await triggerer.stop(); await store.close(); }
  });
}
