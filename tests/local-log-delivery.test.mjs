import assert from 'node:assert/strict';
import test from 'node:test';
import { createSqliteMetadataStore, DAG, LocalExecutor, task } from '../dist/index.js';

for (const secondFails of [false, true]) {
  test(`local tasks preserve the first log error when the next write ${secondFails ? 'fails' : 'succeeds'}`, async () => {
    const store = createSqliteMetadataStore(':memory:');
    const append = store.appendTaskInstanceLog.bind(store);
    const writes = [];
    store.appendTaskInstanceLog = async (...args) => {
      writes.push([args[5], args[6]]);
      if (writes.length === 1) throw new Error('First log write failed');
      if (secondFails) throw new Error('Second log write failed');
      return await append(...args);
    };
    const dag = new DAG({ dagId: 'local_logs', tasks: [task('work', () => {
      console.log('first');
      console.error('second');
      return 42;
    })] });
    try {
      const result = await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
      assert.equal(result.dagRun.state, 'failed');
      assert.equal(result.taskInstances[0].state, 'failed');
      assert.equal(result.taskInstances[0].error.message, 'First log write failed');
      assert.deepEqual(writes, [['stdout', 'first\n'], ['stderr', 'second\n']]);
      const logs = await store.listTaskInstanceLogRecords(dag.dagId, 'run', 'work', -1, 1);
      assert.deepEqual(logs.items.map((row) => row.content), secondFails ? [] : ['second\n']);
    } finally { await store.close(); }
  });
}
