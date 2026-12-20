import assert from 'node:assert/strict';
import { setTimeout as delay } from 'node:timers/promises';
import test from 'node:test';
import { createSqliteMetadataStore, DAG, LocalExecutor, sensor, task } from '../dist/index.js';

async function waitForScheduled(store, dagId) {
  const deadline = Date.now() + 5_000;
  while (Date.now() < deadline) {
    const instance = await store.getTaskInstance(dagId, 'run', 'work');
    if (instance?.state === 'scheduled') return instance;
    await delay(10);
  }
  throw new Error('Task did not enter the scheduled state.');
}

for (const kind of ['task', 'sensor']) {
  for (const state of ['success', 'failed', 'skipped']) {
    test(`${kind} stops waiting when manually marked ${state}`, { timeout: 15_000 }, async () => {
      const store = createSqliteMetadataStore(':memory:');
      const dagId = `waiting_${kind}_${state}`;
      let calls = 0;
      const work = () => { calls++; return true; };
      const waiting = kind === 'task' ? task('work', work, { pool: 'blocked' })
        : sensor('work', work, { pool: 'blocked' });
      const dag = new DAG({ dagId, tasks: [waiting] });
      const executor = new LocalExecutor({ metadataStore: store });
      let running;
      try {
        await store.tryCreatePool({ poolName: 'blocked', slots: 0, description: '', includeDeferred: false });
        running = executor.run(dag, { runId: 'run' });
        const outcome = running.then((result) => ({ result }), (error) => ({ error }));
        const instance = await waitForScheduled(store, dagId);
        assert.equal((await store.patchTaskInstances([], [instance], { newState: state })).state, 'updated');
        const finished = await Promise.race([outcome, delay(5_000, null, { ref: false })]);
        assert.ok(finished, 'The run remained blocked after the task was finalized.');
        assert.ifError(finished.error);
        assert.equal(finished.result.taskInstances[0].state, state);
        assert.equal(finished.result.dagRun.state, state === 'failed' ? 'failed' : 'success');
        assert.equal((await store.getTaskInstance(dagId, 'run', 'work')).state, state);
        assert.equal(calls, 0);
      } finally {
        executor.cancelDagRun(dagId, 'run');
        await running?.catch(() => {});
        await store.close();
      }
    });
  }
}

for (const kind of ['task', 'sensor']) {
  for (const transition of ['claim', 'queued']) {
    test(`${kind} preserves a manual result during ${transition}`, { timeout: 15_000 }, async () => {
      const store = createSqliteMetadataStore(':memory:');
      const dagId = `finalizing_${kind}_${transition}`;
      let calls = 0;
      const work = () => { calls++; return true; };
      const waiting = kind === 'task' ? task('work', work) : sensor('work', work);
      const claim = store.tryClaimTaskSlots;
      const record = store.recordTaskInstanceState;
      let finalized = false;
      const finalize = async () => {
        const instance = await store.getTaskInstance(dagId, 'run', 'work');
        assert.equal((await store.patchTaskInstances([], [instance], { newState: 'success' })).state, 'updated');
        finalized = true;
      };
      if (transition === 'claim') {
        store.tryClaimTaskSlots = async function (...args) {
          const token = await claim.apply(this, args);
          if (token !== null && !finalized) await finalize();
          return token;
        };
      } else {
        store.recordTaskInstanceState = async function (...args) {
          const result = await record.apply(this, args);
          if (args[1].state === 'queued' && !finalized) await finalize();
          return result;
        };
      }
      try {
        const result = await new LocalExecutor({ metadataStore: store })
          .run(new DAG({ dagId, tasks: [waiting] }), { runId: 'run' });
        assert.equal(finalized, true);
        assert.equal(calls, 0);
        assert.equal(result.taskInstances[0].state, 'success');
        assert.equal((await store.db.selectFrom('task_slot_claims').selectAll().execute()).length, 0);
      } finally {
        store.tryClaimTaskSlots = claim;
        store.recordTaskInstanceState = record;
        await store.close();
      }
    });
  }
}

test('a task finalized while being scheduled does not acquire a slot', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const record = store.recordTaskInstanceState;
  let calls = 0, claims = 0, finalized = false;
  const claim = store.tryClaimTaskSlots;
  store.tryClaimTaskSlots = async function (...args) {
    claims++;
    return claim.apply(this, args);
  };
  store.recordTaskInstanceState = async function (...args) {
    const result = await record.apply(this, args);
    if (args[1].state === 'scheduled' && !finalized) {
      const instance = await store.getTaskInstance('scheduled_result', 'run', 'work');
      assert.equal((await store.patchTaskInstances([], [instance], { newState: 'success' })).state, 'updated');
      finalized = true;
    }
    return result;
  };
  try {
    const dag = new DAG({ dagId: 'scheduled_result', tasks: [task('work', () => { calls++; })] });
    const result = await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    assert.equal(finalized, true);
    assert.equal(result.taskInstances[0].state, 'success');
    assert.equal(calls, 0);
    assert.equal(claims, 0);
  } finally {
    store.recordTaskInstanceState = record;
    store.tryClaimTaskSlots = claim;
    await store.close();
  }
});
