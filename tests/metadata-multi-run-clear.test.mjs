import assert from 'node:assert/strict';
import test from 'node:test';
import { createSqliteMetadataStore, DAG, LocalExecutor, task } from '../dist/index.js';

test('clearing several runs adopts the latest version for each run', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const dagId = 'multi_run_clear';
  const makeDag = (description) => new DAG({ dagId, description, tasks: [task('work', () => 1)] });
  const original = makeDag('original');
  const runIds = ['first', 'second'];
  try {
    const executor = new LocalExecutor({ metadataStore: store });
    for (const runId of runIds) await executor.run(original, { runId });
    const previous = await store.getTaskInstance(dagId, runIds[0], 'work');
    await store.saveDagDefinition(makeDag('updated').toDefinition());
    const targets = runIds.map((runId) => ({ dagId, runId, taskId: 'work', mapIndex: -1, maxTries: 1 }));
    const result = await store.clearTaskInstances(targets, { runOnLatestVersion: true, note: 'Rerun' });
    assert.equal(result.state, 'cleared');
    const instances = await Promise.all(runIds.map((runId) => store.getTaskInstance(dagId, runId, 'work')));
    assert.notEqual(instances[0].dagVersionId, previous.dagVersionId);
    assert.equal(instances[0].dagVersionId, instances[1].dagVersionId);
    for (const [index, runId] of runIds.entries()) {
      assert.equal(instances[index].state, 'none');
      assert.equal(instances[index].note, 'Rerun');
      const run = await store.getDagRun(dagId, runId);
      assert.equal(run.state, 'queued');
      assert.equal(run.createdDagVersionId, instances[index].dagVersionId);
    }
  } finally { await store.close(); }
});
