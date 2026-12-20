import assert from 'node:assert/strict';
import { setTimeout as delay } from 'node:timers/promises';
import test from 'node:test';
import {
  asset, AssetWatcher, createSqliteMetadataStore, DAG, eventTrigger, LocalExecutor,
  registerEventTrigger, task, timeTrigger, TriggererService, TriggerRegistry,
} from '../dist/index.js';

test('stalled renewals stop task triggers and asset watchers at the lease deadline', { timeout: 12_000 }, async () => {
  const store = createSqliteMetadataStore(':memory:');
  const stopped = new Set();
  const renewing = new Set();
  let release;
  const gate = new Promise((resolve) => { release = resolve; });
  const waitForAbort = (kind, signal) => new Promise((resolve) => {
    const finish = () => { stopped.add(kind); resolve(null); };
    if (signal.aborted) finish();
    else signal.addEventListener('abort', finish, { once: true });
  });
  const registry = new TriggerRegistry()
    .register('wait', () => ({ run: (signal) => waitForAbort('task', signal) }))
    .registerEvent('wait', () => ({ async *run(signal) { await waitForAbort('watcher', signal); } }));
  const triggerer = new TriggererService({ metadataStore: store, triggerRegistry: registry,
    leaseDurationMs: 1000, onError: (error) => assert.fail(error) });
  store.renewTaskTriggerLease = async () => { renewing.add('task'); await gate; return false; };
  store.renewAssetWatcherLease = async () => { renewing.add('watcher'); await gate; return false; };
  try {
    const dag = new DAG({ dagId: 'stalled_trigger', tasks: [task('work', ({ defer }) => defer({ type: 'wait', args: {} }))] });
    await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    const source = asset('test://stalled-watcher', { watchers: [new AssetWatcher('watch', eventTrigger('wait'))] });
    await store.registerAssets([source.toDefinition()]);
    await store.syncAssetWatcherDefinitions([source.toDefinition()]);
    await triggerer.runOnce();
    const deadline = Date.now() + 5000;
    while (stopped.size < 2 && Date.now() < deadline) await delay(10);
    assert.deepEqual([...renewing].sort(), ['task', 'watcher']);
    assert.deepEqual([...stopped].sort(), ['task', 'watcher']);
    release();
    await triggerer.stop();
    const trigger = await store.db.selectFrom('task_triggers').selectAll().executeTakeFirstOrThrow();
    const watcher = await store.db.selectFrom('asset_watchers').selectAll().executeTakeFirstOrThrow();
    assert.equal(trigger.state, 'running');
    assert.equal(trigger.event_json, null);
    assert.equal(watcher.state, 'running');
    assert.deepEqual(await store.listAssetEvents(['test://stalled-watcher']), []);
  } finally { release(); await triggerer.stop(); await store.close(); }
});

test('custom registries fall back to default triggers and take precedence for events', { timeout: 15_000 }, async () => {
  const store = createSqliteMetadataStore(':memory:');
  const errors = [];
  const event = (value) => () => ({ async *run() { yield { value }; } });
  registerEventTrigger('fallback_event', event('default'));
  registerEventTrigger('override_event', event('default'));
  const registry = new TriggerRegistry().registerEvent('override_event', event('custom'));
  const triggerer = new TriggererService({ metadataStore: store, triggerRegistry: registry,
    onError: (error) => errors.push(error) });
  try {
    const dag = new DAG({ dagId: 'default_trigger', tasks: [task('work', ({ defer }) => defer(timeTrigger(new Date(0))))] });
    await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    const sources = ['fallback_event', 'override_event'].map((type) =>
      asset('test://' + type, { watchers: [new AssetWatcher('watch', eventTrigger(type))] }).toDefinition());
    await store.registerAssets(sources);
    await store.syncAssetWatcherDefinitions(sources);
    await triggerer.runOnce();
    const deadline = Date.now() + 5000;
    let events;
    while (Date.now() < deadline) {
      if (errors.length) throw errors[0];
      events = await store.listAssetEvents(sources.map((source) => source.uri));
      const triggers = await store.db.selectFrom('task_triggers').select('state').execute();
      if (events.length === 2 && triggers[0]?.state === 'fired') break;
      await delay(10);
    }
    assert.deepEqual(events.map((item) => item.extra.payload.value).sort(), ['custom', 'default']);
    assert.equal((await store.db.selectFrom('task_triggers').select('state').executeTakeFirstOrThrow()).state, 'fired');
    assert.deepEqual(errors, []);
  } finally { await triggerer.stop(); await store.close(); }
});
