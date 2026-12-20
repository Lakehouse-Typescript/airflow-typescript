import assert from 'node:assert/strict';
import test from 'node:test';
import { createSqliteMetadataStore, DAG, LocalExecutor, sensor, task } from '../dist/index.js';

for (const kind of ['task', 'sensor']) {
  const makeWork = (call) => kind === 'task'
    ? task('work', call, { maxActiveTisPerDag: 1 })
    : sensor('work', call, { maxActiveTisPerDag: 1 });

  for (const method of ['listActiveTaskInstancesForTask', 'tryClaimTaskSlots']) {
    test(`${kind} records a ${method} failure without running`, async () => {
      const store = createSqliteMetadataStore(':memory:');
      let calls = 0;
      let failures = 0;
      store[method] = async () => { failures++; throw new Error('Admission storage unavailable'); };
      try {
        const dag = new DAG({ dagId: 'slot_failure', tasks: [makeWork(() => { calls++; return true; })] });
        const result = await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
        assert.equal(result.dagRun.state, 'failed');
        assert.equal(result.taskInstances[0].state, 'failed');
        assert.match(result.taskInstances[0].error.message, /Admission storage unavailable/);
        assert.equal(calls, 0);
        assert.equal(failures, 1);
        assert.deepEqual(await store.db.selectFrom('task_slot_claims').selectAll().execute(), []);
      } finally { await store.close(); }
    });
  }

  test(`${kind} releases a claim that arrives after cancellation`, { timeout: 10_000 }, async () => {
    const store = createSqliteMetadataStore(':memory:');
    const executor = new LocalExecutor({ metadataStore: store });
    const claim = store.tryClaimTaskSlots.bind(store);
    const release = store.releaseTaskSlotClaim.bind(store);
    let issued, unblock, released, calls = 0, running;
    const claimIssued = new Promise((resolve) => { issued = resolve; });
    const gate = new Promise((resolve) => { unblock = resolve; });
    const claimReleased = new Promise((resolve) => { released = resolve; });
    store.tryClaimTaskSlots = async (...args) => {
      const token = await claim(...args);
      assert.ok(token);
      issued();
      await gate;
      return token;
    };
    store.releaseTaskSlotClaim = async (token) => {
      await release(token);
      released();
    };
    try {
      const dag = new DAG({ dagId: 'slot_cancel', tasks: [makeWork(() => { calls++; return true; })] });
      running = executor.run(dag, { runId: 'run' });
      const outcome = running.then((result) => ({ result }), (error) => ({ error }));
      await claimIssued;
      const reason = new Error('Stop admission');
      assert.equal(executor.cancelDagRun(dag.dagId, 'run', reason), true);
      unblock();
      await claimReleased;
      assert.equal((await outcome).error, reason);
      assert.equal(calls, 0);
      assert.deepEqual(await store.db.selectFrom('task_slot_claims').selectAll().execute(), []);
    } finally {
      unblock();
      executor.cancelDagRun('slot_cancel', 'run');
      await running?.catch(() => {});
      await store.close();
    }
  });
}

for (const method of ['getPool', 'listActiveTaskInstancesForTask', 'tryClaimTaskSlots']) {
  for (const fail of [false, true]) test(`a cancelled admission handles ${method} ${fail ? 'failure' : 'completion'}`, { timeout: 15_000 }, async () => {
    const store = createSqliteMetadataStore(':memory:');
    const executor = new LocalExecutor({ metadataStore: store });
    const original = store[method];
    let entered, resume, calls = 0, running;
    const reading = new Promise((resolve) => { entered = resolve; });
    const gate = new Promise((resolve) => { resume = resolve; });
    store[method] = async (...args) => {
      entered();
      await gate;
      if (fail) throw new Error('Admission metadata unavailable');
      return await original.apply(store, args);
    };
    const makeDag = (id) => new DAG({ dagId: id, tasks: [task('work', () => { calls++; return 'done'; },
      { maxActiveTisPerDag: 1 })] });
    try {
      running = executor.run(makeDag('cancelled_admission'), { runId: 'run' });
      const outcome = running.then((result) => ({ result }), (error) => ({ error }));
      await reading;
      const cancelled = new Error('Stop admission');
      assert.equal(executor.cancelDagRun('cancelled_admission', 'run', cancelled), true);
      resume();
      assert.equal((await outcome).error, cancelled);
      store[method] = original;
      const next = await executor.run(makeDag('next_admission'), { runId: 'run' });
      assert.equal(next.dagRun.state, 'success');
      assert.equal(calls, 1);
      assert.deepEqual(await store.db.selectFrom('task_slot_claims').selectAll().execute(), []);
    } finally {
      resume();
      store[method] = original;
      executor.cancelDagRun('cancelled_admission', 'run');
      await running?.catch(() => {});
      await store.close();
    }
  });
}
