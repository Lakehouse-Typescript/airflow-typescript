import assert from 'node:assert/strict';
import { setImmediate as nextTurn } from 'node:timers/promises';
import test from 'node:test';
import { createSqliteMetadataStore, DAG, LocalExecutor, task } from '../dist/index.js';

function deferred() {
  let resolve;
  const promise = new Promise((done) => { resolve = done; });
  return { promise, resolve };
}

for (const [cancel, fail] of [[false, true], [true, true], [true, false]]) {
  test(`a waiting task handles a ${fail ? 'failed' : 'completed'} metadata read${cancel ? ' after cancellation' : ''}`, {
    timeout: 15_000,
  }, async () => {
    const store = createSqliteMetadataStore(':memory:');
    const executor = new LocalExecutor({ metadataStore: store });
    const getPool = store.getPool.bind(store);
    const getInstance = store.getTaskInstance.bind(store);
    const started = deferred();
    const poolRead = deferred();
    const releaseWork = deferred();
    const readStarted = deferred();
    const releaseRead = deferred();
    let armed = false;
    let calls = 0;
    let running;
    store.getPool = async (name) => {
      const pool = await getPool(name);
      if (name === 'blocked') poolRead.resolve();
      return pool;
    };
    store.getTaskInstance = async (...args) => {
      if (armed && args[2] === 'waiting') {
        armed = false;
        readStarted.resolve();
        await releaseRead.promise;
        if (fail) throw new Error('Waiting task metadata unavailable');
      }
      return await getInstance(...args);
    };
    const dag = new DAG({ dagId: 'waiting_read', tasks: [
      task('first', async () => { started.resolve(); await releaseWork.promise; }, { priorityWeight: 100 }),
      task('waiting', () => { calls++; }, { pool: 'blocked' }),
    ] });
    try {
      await store.tryCreatePool({ poolName: 'blocked', slots: 0, description: null, includeDeferred: false });
      running = executor.run(dag, { runId: 'run' });
      const outcome = running.then((result) => ({ result }), (error) => ({ error }));
      await Promise.all([started.promise, poolRead.promise]);
      await nextTurn();
      armed = true;
      releaseWork.resolve();
      await readStarted.promise;
      const reason = new Error('Stop the waiting run');
      if (cancel) assert.equal(executor.cancelDagRun(dag.dagId, 'run', reason), true);
      releaseRead.resolve();
      const finished = await outcome;
      if (cancel) {
        assert.equal(finished.error, reason);
      } else {
        assert.ifError(finished.error);
        const waiting = finished.result.taskInstances.find((instance) => instance.taskId === 'waiting');
        assert.equal(waiting.state, 'failed');
        assert.match(waiting.error.message, /Waiting task metadata unavailable/);
      }
      assert.equal(calls, 0);
    } finally {
      releaseWork.resolve();
      releaseRead.resolve();
      executor.cancelDagRun(dag.dagId, 'run');
      await running?.catch(() => {});
      store.getPool = getPool;
      store.getTaskInstance = getInstance;
      await store.close();
    }
  });
}
