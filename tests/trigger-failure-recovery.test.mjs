import assert from 'node:assert/strict';
import { setTimeout as delay } from 'node:timers/promises';
import test from 'node:test';
import {
  asset, AssetWatcher, AsyncCallback, createSqliteMetadataStore, DAG, eventTrigger, LocalExecutor,
  task, TriggererService, TriggerRegistry,
} from '../dist/index.js';

async function until(check) {
  const deadline = Date.now() + 15_000;
  while (Date.now() < deadline) {
    const value = await check();
    if (value) return value;
    await delay(20);
  }
  throw new Error('Trigger processing did not finish.');
}

test('asset watchers record failed and empty event streams with a retry time', { timeout: 30_000 }, async () => {
  const store = createSqliteMetadataStore(':memory:');
  const errors = [];
  const registry = new TriggerRegistry()
    .registerEvent('invalid.stream', () => ({ run: () => [] }))
    .registerEvent('empty.stream', () => ({ async *run() {} }))
    .registerEvent('failed.stream', () => ({ async *run() { throw new Error('Source unavailable'); } }));
  const source = asset('test://failed-watchers', { watchers: ['invalid', 'empty', 'failed'].map((name) =>
    new AssetWatcher(name, eventTrigger(name + '.stream'))) });
  const triggerer = new TriggererService({ metadataStore: store, triggerRegistry: registry,
    onError: (error) => errors.push(error) });
  try {
    await store.registerAssets([source.toDefinition()]);
    await store.syncAssetWatcherDefinitions([source.toDefinition()]);
    await triggerer.runOnce();
    const rows = await until(async () => {
      const values = await store.db.selectFrom('asset_watchers').selectAll().execute();
      return values.length === 3 && values.every((item) => item.state === 'failed') ? values : null;
    });
    assert.ok(rows.every((item) => item.consecutive_failures === 1 && item.next_attempt_at !== null));
    assert.equal(errors.length, 3);
    assert.match(errors.map((error) => error.message).join('\n'), /async iterable/);
    assert.match(errors.map((error) => error.message).join('\n'), /without emitting/);
    assert.match(errors.map((error) => error.message).join('\n'), /Source unavailable/);
    await triggerer.runOnce();
    assert.equal(errors.length, 3);
  } finally { await triggerer.stop(); await store.close(); }
});

test('async deadline callbacks retry unavailable queues and failed callbacks', { timeout: 30_000 }, async () => {
  const store = createSqliteMetadataStore(':memory:');
  const errors = [];
  const triggerer = new TriggererService({ metadataStore: store, onError: (error) => errors.push(error),
    deadlineCallbackQueues: { custom: async (callback, invocation) => { await callback(invocation); } } });
  try {
    const dag = new DAG({ dagId: 'failed_deadlines', tasks: [task('work', () => 1)] });
    const result = await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    await store.db.updateTable('dag_runs').set({ state: 'running', end_date: null })
      .where('dag_id', '=', dag.dagId).execute();
    const due = new Date();
    const names = ['missing_queue', 'failed_callback', 'missing_callback'];
    await store.planDagRunDeadlines(dag.dagId, 'run', due, names.map((name) => ({
      name, reference: { kind: 'dagrun_queued_at' }, intervalMs: 0, callbackKind: 'async',
      queue: name === 'missing_queue' ? 'unconfigured' : name === 'failed_callback' ? 'custom' : 'default',
      deadlineAt: due, state: 'pending',
    })));
    const deadlines = await store.listDueDagRunDeadlines('async', new Date());
    assert.equal(deadlines.length, 3);
    for (const deadline of deadlines) {
      const callback = deadline.name === 'missing_callback' ? { queue: 'default', kwargs: {} }
        : new AsyncCallback(async () => { throw new Error('Delivery failed'); }, { queue: deadline.queue });
      assert.equal(await triggerer.dispatchDeadlineCallback({
        deadline, callback, context: { dag_run: result.dagRun, deadline: { name: deadline.name, deadline_time: due } },
      }), true);
    }
    await until(() => errors.length === 3);
    assert.match(errors.map((error) => error.message).join('\n'), /not configured/);
    assert.match(errors.map((error) => error.message).join('\n'), /Delivery failed/);
    assert.deepEqual(await store.listDueDagRunDeadlines('async', new Date()), []);
  } finally { await triggerer.stop(); await store.close(); }
});

test('event streams report iterator errors and release cleanly on shutdown', { timeout: 30_000 }, async () => {
  const store = createSqliteMetadataStore(':memory:');
  const errors = [];
  let started = false;
  let returned = false;
  const registry = new TriggerRegistry()
    .registerEvent('sync.error', () => ({ run: () => ({
      [Symbol.asyncIterator]() { return { next() { throw new Error('Synchronous read failed'); } }; },
    }) }))
    .registerEvent('async.error', () => ({ run: () => ({
      [Symbol.asyncIterator]() { return { next() { return Promise.reject(new Error('Asynchronous read failed')); } }; },
    }) }))
    .registerEvent('stopping.stream', () => ({ run: (signal) => ({
      [Symbol.asyncIterator]() {
        return {
          next() {
            started = true;
            return new Promise((_resolve, reject) => {
              if (signal.aborted) reject(new Error('Stopped'));
              else signal.addEventListener('abort', () => reject(new Error('Stopped')), { once: true });
            });
          },
          return() { returned = true; throw new Error('Iterator already closed'); },
        };
      },
    }) }));
  const source = asset('test://iterator-errors', { watchers: [
    new AssetWatcher('sync', eventTrigger('sync.error')),
    new AssetWatcher('async', eventTrigger('async.error')),
    new AssetWatcher('stopping', eventTrigger('stopping.stream')),
  ] });
  const triggerer = new TriggererService({ metadataStore: store, triggerRegistry: registry,
    onError: (error) => errors.push(error.message) });
  try {
    await store.registerAssets([source.toDefinition()]);
    await store.syncAssetWatcherDefinitions([source.toDefinition()]);
    await triggerer.runOnce();
    await until(async () => started && errors.length === 2);
    await triggerer.stop();
    assert.equal(returned, true);
    assert.deepEqual(errors.sort(), ['Asynchronous read failed', 'Synchronous read failed']);
    const rows = await store.db.selectFrom('asset_watchers').selectAll().execute();
    assert.equal(rows.filter((row) => row.state === 'failed').length, 2);
    assert.equal(rows.filter((row) => row.state === 'waiting').length, 1);
  } finally { await triggerer.stop(); await store.close(); }
});
