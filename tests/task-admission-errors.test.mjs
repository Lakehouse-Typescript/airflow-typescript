import assert from 'node:assert/strict';
import test from 'node:test';
import { createSqliteMetadataStore, DAG, LocalExecutor, sensor, task } from '../dist/index.js';

for (const kind of ['task', 'sensor']) {
  for (const failure of ['missing_pool', 'pool_read', 'active_read', 'claim']) {
    test(`${kind} records ${failure} admission errors while other tasks proceed`, { timeout: 30_000 }, async () => {
      const store = createSqliteMetadataStore(':memory:');
      const method = { pool_read: 'getPool', active_read: 'listActiveTaskInstancesForTask', claim: 'tryClaimTaskSlots' }[failure];
      const original = method === undefined ? undefined : store[method];
      let calls = 0;
      try {
        await store.initialize();
        if (failure !== 'missing_pool') {
          await store.tryCreatePool({ poolName: 'special_pool', slots: 2, description: '', includeDeferred: false });
          store[method] = async function (...args) {
            const target = failure === 'pool_read' ? args[0] === 'special_pool'
              : failure === 'active_read' ? args[1] === 'bad' : args[0].taskId === 'bad';
            if (target) throw new Error(failure + ' unavailable');
            return await original.apply(this, args);
          };
        }
        const options = { pool: 'special_pool', maxActiveTisPerDag: 1 };
        const work = () => { calls++; return true; };
        const bad = kind === 'task' ? task('bad', work, options) : sensor('bad', work, options);
        const dag = new DAG({ dagId: 'admission_errors', tasks: [bad, task('healthy', () => 42)] });
        const result = await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
        const instances = Object.fromEntries(result.taskInstances.map((item) => [item.taskId, item]));
        assert.equal(instances.bad.state, 'failed');
        assert.match(instances.bad.error.message, failure === 'missing_pool' ? /does not exist/ : new RegExp(failure + ' unavailable'));
        assert.equal(instances.healthy.state, 'success');
        assert.equal(instances.healthy.result, 42);
        assert.equal(calls, 0);
      } finally {
        if (method !== undefined) store[method] = original;
        await store.close();
      }
    });
  }
}

test('admission failures preserve messages from non-Error rejections', async () => {
  const store = createSqliteMetadataStore(':memory:');
  store.getPool = async () => { throw 'pool unavailable'; };
  try {
    const dag = new DAG({ dagId: 'non_error_admission', tasks: [task('work', () => assert.fail('Task ran.'))] });
    const result = await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    assert.equal(result.dagRun.state, 'failed');
    assert.deepEqual(result.taskInstances[0].error, { name: 'Error', message: 'pool unavailable', stack: null });
  } finally { await store.close(); }
});
