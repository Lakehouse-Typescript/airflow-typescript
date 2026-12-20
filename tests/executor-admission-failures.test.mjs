import assert from 'node:assert/strict';
import test from 'node:test';
import { createSqliteMetadataStore, DAG, LocalExecutor, sensor, task } from '../dist/index.js';

for (const kind of ['task', 'sensor']) {
  for (const operation of ['getPool', 'listActiveTaskInstancesForTask', 'tryClaimTaskSlots']) {
    test(`${kind} records a failed admission when ${operation} is unavailable`, async () => {
      const store = createSqliteMetadataStore(':memory:');
      const original = store[operation].bind(store);
      let reads = 0;
      let calls = 0;
      store[operation] = async (...args) => {
        if (++reads === 1) throw new Error('Admission metadata unavailable');
        return original(...args);
      };
      const options = { maxActiveTisPerDag: 1 };
      const work = kind === 'sensor' ? sensor('work', () => { calls++; return true; }, options)
        : task('work', () => { calls++; return 1; }, options);
      try {
        const result = await new LocalExecutor({ metadataStore: store })
          .run(new DAG({ dagId: `admission_${kind}_${operation}`, tasks: [work] }), { runId: 'run' });
        assert.equal(result.dagRun.state, 'failed');
        assert.equal(result.taskInstances[0].state, 'failed');
        assert.match(result.taskInstances[0].error.message, /Admission metadata unavailable/);
        assert.equal(calls, 0);
        assert.equal(reads, 1);
      } finally { await store.close(); }
    });
  }
}
