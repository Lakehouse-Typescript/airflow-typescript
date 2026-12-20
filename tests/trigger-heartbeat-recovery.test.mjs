import assert from 'node:assert/strict';
import { setTimeout as delay } from 'node:timers/promises';
import test from 'node:test';
import { createSqliteMetadataStore, DAG, LocalExecutor, task, TriggererService, TriggerRegistry } from '../dist/index.js';

async function until(check) {
  const deadline = Date.now() + 30_000;
  while (Date.now() < deadline) {
    if (await check()) return;
    await delay(25);
  }
  throw new Error('Trigger heartbeat did not finish.');
}

test('a trigger retries a failed renewal and stops after another owner takes its lease', {
  timeout: 45_000,
}, async () => {
  const store = createSqliteMetadataStore(':memory:');
  const errors = [];
  let release, stopped = false;
  const registry = new TriggerRegistry()
    .register('recover', () => ({ run: (signal) => new Promise((resolve) => {
      release = () => resolve({ recovered: true });
      if (signal.aborted) resolve(null);
      else signal.addEventListener('abort', () => resolve(null), { once: true });
    }) }))
    .register('lose', () => ({ run: (signal) => new Promise((resolve) => {
      const stop = () => { stopped = true; resolve(null); };
      if (signal.aborted) stop();
      else signal.addEventListener('abort', stop, { once: true });
    }) }));
  const dag = new DAG({ dagId: 'heartbeat', tasks: ['recover', 'lose'].map((type) =>
    task(type, (context) => context.defer({ type, args: {} }))) });
  const triggerer = new TriggererService({ metadataStore: store, triggerRegistry: registry,
    leaseDurationMs: 9000, onError: (error) => errors.push(error) });
  try {
    await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    const triggers = await store.listTaskTriggersForExecution();
    const recoverId = triggers.find((item) => item.taskId === 'recover').triggerId;
    const lostId = triggers.find((item) => item.taskId === 'lose').triggerId;
    const renew = store.renewTaskTriggerLease.bind(store);
    let attempts = 0;
    store.renewTaskTriggerLease = async (id, owner, expiresAt) => {
      if (id === lostId) {
        await store.db.updateTable('task_triggers').set({ lease_owner: 'replacement' })
          .where('trigger_id', '=', id).execute();
        return false;
      }
      assert.equal(id, recoverId);
      if (++attempts === 1) throw new Error('Temporary renewal failure');
      const renewed = await renew(id, owner, expiresAt);
      if (renewed) release();
      return renewed;
    };
    await triggerer.runOnce();
    const row = (id) => store.db.selectFrom('task_triggers').selectAll().where('trigger_id', '=', id).executeTakeFirstOrThrow();
    await until(async () => stopped && (await row(recoverId)).state === 'fired');
    assert.equal(attempts, 2);
    assert.deepEqual(errors.map((error) => error.message), ['Temporary renewal failure']);
    assert.equal((await row(lostId)).state, 'running');
    assert.equal((await row(lostId)).lease_owner, 'replacement');
    assert.equal((await row(lostId)).event_json, null);
  } finally { await triggerer.stop(); await store.close(); }
});
