import assert from 'node:assert/strict';
import test from 'node:test';
import { createSqliteMetadataStore, DAG, LocalExecutor, task, taskGroup } from '../dist/index.js';

test('loop gates retain their output settings when DAG defaults suppress XComs', async () => {
  const store = createSqliteMetadataStore(':memory:');
  try {
    const loop = taskGroup('loop', () => task('step', ({ loop }) => loop.index,
      { doXcomPush: true, multipleOutputs: false }))
      .loop({ maxIterations: 4, until: ({ result }) => result === 3 });
    const dag = new DAG({ dagId: 'loop_outputs', defaultArgs: { doXcomPush: false, multipleOutputs: true }, tasks: [loop] });
    const result = await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    assert.equal(result.dagRun.state, 'success');
    assert.deepEqual(result.taskInstances.filter((item) => item.taskId === 'loop.step').map((item) => item.result), [1, 2, 3]);
    const gate = loop.loopDefinition.gateTaskId;
    const records = (await store.listXComRecords('loop_outputs', 'run')).filter((item) => item.taskId === gate);
    assert.deepEqual(records.map((item) => item.key), ['return_value', 'return_value', 'return_value']);
  } finally {
    await store.close();
  }
});
