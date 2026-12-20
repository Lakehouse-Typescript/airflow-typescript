import assert from 'node:assert/strict';
import test from 'node:test';
import {
  asset, AssetWatcher, createSqliteMetadataStore, DAG, eventTrigger, LocalExecutor, task, TriggererService, TriggerRegistry,
} from '../dist/index.js';

for (const kind of ['task', 'watcher']) {
  test(`shutdown releases a ${kind} lease when in-flight work fails`, { timeout: 30_000 }, async () => {
    const store = createSqliteMetadataStore(':memory:');
    const errors = [];
    let started, resume;
    const ready = new Promise((resolve) => { started = resolve; });
    const gate = new Promise((resolve) => { resume = resolve; });
    const registry = new TriggerRegistry()
      .register('example', () => ({ run() { started(); return new Promise(() => {}); } }))
      .registerEvent('example', () => ({ async *run() { yield { value: 1 }; } }));
    const triggerer = new TriggererService({ metadataStore: store, triggerRegistry: registry,
      onError: (error) => errors.push(error) });
    const fire = store.fireAssetWatcherEvent;
    try {
      if (kind === 'task') {
        const dag = new DAG({ dagId: 'stopping', tasks: [
          task('work', ({ defer }) => defer({ type: 'example', args: {} })),
        ] });
        await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
      } else {
        const source = asset('test://stopping', { watchers: [new AssetWatcher('watch', eventTrigger('example'))] });
        await store.registerAssets([source.toDefinition()]);
        await store.syncAssetWatcherDefinitions([source.toDefinition()]);
        store.fireAssetWatcherEvent = async () => {
          started();
          await gate;
          throw new Error('Storage stopped');
        };
      }
      await triggerer.runOnce();
      await ready;
      const stopping = triggerer.stop();
      resume();
      await stopping;
      const row = await store.db.selectFrom(kind === 'task' ? 'task_triggers' : 'asset_watchers')
        .selectAll().executeTakeFirstOrThrow();
      assert.equal(row.state, 'waiting');
      assert.equal(row.lease_owner, null);
      assert.deepEqual(errors, []);
    } finally {
      resume();
      store.fireAssetWatcherEvent = fire;
      await triggerer.stop();
      await store.close();
    }
  });
}

test('a trigger stopped during startup releases its lease', { timeout: 15_000 }, async () => {
  const store = createSqliteMetadataStore(':memory:');
  let started, stopping, aborted;
  const ready = new Promise((resolve) => { started = resolve; });
  const registry = new TriggerRegistry().register('stop_on_start', () => ({
    run(signal) {
      stopping = triggerer.stop();
      aborted = signal.aborted;
      started();
      return new Promise(() => {});
    },
  }));
  const triggerer = new TriggererService({ metadataStore: store, triggerRegistry: registry, onError: assert.fail });
  try {
    const dag = new DAG({ dagId: 'stop_on_start', tasks: [
      task('work', ({ defer }) => defer({ type: 'stop_on_start', args: {} })),
    ] });
    await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    await triggerer.runOnce();
    await ready;
    await stopping;
    assert.equal(aborted, true);
    const row = await store.db.selectFrom('task_triggers').selectAll().executeTakeFirstOrThrow();
    assert.equal(row.state, 'waiting');
    assert.equal(row.lease_owner, null);
  } finally { await triggerer.stop(); await store.close(); }
});
