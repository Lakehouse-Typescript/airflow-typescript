import assert from 'node:assert/strict';
import { setTimeout as delay } from 'node:timers/promises';
import test from 'node:test';
import { createSqliteMetadataStore, DAG, LocalExecutor, sensor, task } from '../dist/index.js';

for (const kind of ['task', 'sensor']) {
  const makeWork = (call) => kind === 'task'
    ? task('work', call, { pool: 'limited' })
    : sensor('work', call, { pool: 'limited' });

  for (const failure of ['missing', 'storage']) {
    test(`${kind} records a ${failure} pool failure`, async () => {
      const store = createSqliteMetadataStore(':memory:');
      const getPool = store.getPool;
      let calls = 0;
      try {
        if (failure === 'storage') store.getPool = async () => { throw new Error('Pool storage unavailable'); };
        const dag = new DAG({ dagId: 'pool_failure', tasks: [makeWork(() => { calls++; return true; })] });
        const result = await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
        assert.equal(result.dagRun.state, 'failed');
        assert.equal(result.taskInstances[0].state, 'failed');
        assert.match(result.taskInstances[0].error.message, failure === 'storage' ? /storage unavailable/ : /does not exist/);
        assert.equal(calls, 0);
      } finally {
        store.getPool = getPool;
        await store.close();
      }
    });
  }

  test(`${kind} releases its wait when the run is cancelled`, { timeout: 10_000 }, async () => {
    const store = createSqliteMetadataStore(':memory:');
    const executor = new LocalExecutor({ metadataStore: store });
    let calls = 0;
    let running;
    try {
      await store.tryCreatePool({ poolName: 'limited', slots: 0, description: null, includeDeferred: false });
      const dag = new DAG({ dagId: 'pool_cancel', tasks: [makeWork(() => { calls++; return true; })] });
      running = executor.run(dag, { runId: 'run' });
      const outcome = running.then((result) => ({ result }), (error) => ({ error }));
      for (let attempt = 0; attempt < 500; attempt++) {
        if ((await store.getTaskInstance(dag.dagId, 'run', 'work'))?.state === 'scheduled') break;
        await delay(10);
      }
      assert.equal((await store.getTaskInstance(dag.dagId, 'run', 'work')).state, 'scheduled');
      const reason = new Error('Stop waiting');
      assert.equal(executor.cancelDagRun(dag.dagId, 'run', reason), true);
      assert.equal((await outcome).error, reason);
      assert.equal((await store.getTaskInstance(dag.dagId, 'run', 'work')).state, 'skipped');
      assert.equal(calls, 0);
      assert.equal(executor.cancelDagRun(dag.dagId, 'run'), false);
    } finally {
      executor.cancelDagRun('pool_cancel', 'run');
      await running?.catch(() => {});
      await store.close();
    }
  });
}
