import assert from 'node:assert/strict';
import test from 'node:test';
import { createSqliteMetadataStore, DAG, LocalExecutor, sensor, task } from '../dist/index.js';

for (const kind of ['task', 'sensor']) {
  for (const state of ['queued', 'clear', 'running', 'failed']) {
    test(`${kind} releases its slot when the ${state} write fails`, { timeout: 15_000 }, async () => {
      const store = createSqliteMetadataStore(':memory:');
      const record = store.recordTaskInstanceState;
      const clear = store.clearTaskXCom;
      const failure = new Error(`Cannot persist ${state}`);
      let writes = 0, calls = 0;
      if (state === 'clear') {
        store.clearTaskXCom = async () => { writes++; throw failure; };
      }
      store.recordTaskInstanceState = async function (...args) {
        if (args[1].state === state) { writes++; throw failure; }
        return await record.apply(this, args);
      };
      const work = () => { calls++; throw new Error('Task failed'); };
      const dag = new DAG({ dagId: 'state_write_failure', tasks: [kind === 'task' ? task('work', work) : sensor('work', work)] });
      try {
        await assert.rejects(new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' }),
          (error) => error === failure);
        assert.equal(writes, 1);
        assert.equal(calls, state === 'failed' ? 1 : 0);
        assert.deepEqual(await store.db.selectFrom('task_slot_claims').selectAll().execute(), []);
      } finally {
        store.recordTaskInstanceState = record;
        store.clearTaskXCom = clear;
        await store.close();
      }
    });
  }

  test(`${kind} does not rerun successful work when its final state cannot be saved`, { timeout: 15_000 }, async () => {
    const store = createSqliteMetadataStore(':memory:');
    const record = store.recordTaskInstanceState;
    const failure = new Error('Cannot persist success');
    let writes = 0, calls = 0;
    store.recordTaskInstanceState = async function (...args) {
      if (args[1].state === 'success') { writes++; throw failure; }
      return await record.apply(this, args);
    };
    const work = () => { calls++; return true; };
    const options = { retries: 1, retryDelayMs: 0 };
    const dag = new DAG({ dagId: 'success_write_failure', tasks: [
      kind === 'task' ? task('work', work, options) : sensor('work', work, options),
    ] });
    try {
      await assert.rejects(new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' }),
        (error) => error === failure);
      assert.equal(writes, 1);
      assert.equal(calls, 1);
      assert.deepEqual(await store.db.selectFrom('task_slot_claims').selectAll().execute(), []);
    } finally {
      store.recordTaskInstanceState = record;
      await store.close();
    }
  });
}

for (const state of ['up_for_reschedule', 'scheduled', 'failed']) {
  test(`sensor propagates a ${state} write failure without retrying the poke`, { timeout: 15_000 }, async () => {
    const store = createSqliteMetadataStore(':memory:');
    const record = store.recordTaskInstanceState;
    const failure = new Error(`Cannot persist ${state}`);
    let writes = 0, calls = 0, rescheduled = false;
    store.recordTaskInstanceState = async function (...args) {
      const next = args[1].state;
      if (next === 'up_for_reschedule') rescheduled = true;
      if (next === state && (state === 'failed' || state === 'up_for_reschedule' || rescheduled)) {
        writes++;
        throw failure;
      }
      return await record.apply(this, args);
    };
    const dag = new DAG({ dagId: 'sensor_write_failure', tasks: [sensor('wait', () => {
      calls++;
      return false;
    }, { mode: 'reschedule', timeoutMs: state === 'failed' ? 0 : 2000, pokeIntervalMs: 1,
      retries: 1, retryDelayMs: 0 })] });
    try {
      await assert.rejects(new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' }),
        (error) => error === failure);
      assert.equal(writes, 1);
      assert.equal(calls, 1);
      assert.deepEqual(await store.db.selectFrom('task_slot_claims').selectAll().execute(), []);
    } finally {
      store.recordTaskInstanceState = record;
      await store.close();
    }
  });
}

for (const [values, state, mapIndex] of [[[1, 2], 'scheduled', 1], [[], 'skipped', -1]]) {
  test(`mapped tasks propagate a ${state} write failure`, { timeout: 15_000 }, async () => {
    const store = createSqliteMetadataStore(':memory:');
    const record = store.recordTaskInstanceState;
    const failure = new Error(`Cannot persist ${state}`);
    let calls = 0, failedWrites = 0;
    store.recordTaskInstanceState = async function (...args) {
      const [instance, event] = args;
      if (event.state === 'failed') failedWrites++;
      if (event.state === state && instance.mapIndex === mapIndex) throw failure;
      return await record.apply(this, args);
    };
    const mapped = task('work', () => { calls++; }).expand({ value: values });
    try {
      await assert.rejects(new LocalExecutor({ metadataStore: store })
        .run(new DAG({ dagId: 'mapped_write_failure', tasks: [mapped] }), { runId: 'run' }),
      (error) => error === failure);
      assert.equal(calls, 0);
      assert.equal(failedWrites, 0);
    } finally {
      store.recordTaskInstanceState = record;
      await store.close();
    }
  });
}
