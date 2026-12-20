import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import { createSqliteMetadataStore, DAG, LocalExecutor, task } from '../dist/index.js';

test('cancellation preserves a result finalized between metadata reads', { timeout: 15000 }, async () => {
  const store = createSqliteMetadataStore(':memory:');
  const dagId = 'cancel_finalize_' + randomUUID();
  let started, finalizeOnRead = false, finalized = false;
  const ready = new Promise(resolve => { started = resolve; });
  const dag = new DAG({ dagId, tasks: [task('work', () => {
    started();
    return new Promise(() => {});
  }, { retries: 2 })] });
  const executor = new LocalExecutor({ metadataStore: store });
  const originalRead = store.getTaskInstance.bind(store);
  store.getTaskInstance = async (...args) => {
    const snapshot = await originalRead(...args);
    if (finalizeOnRead && snapshot?.state === 'running') {
      finalizeOnRead = false;
      const result = await store.patchTaskInstances([], [snapshot], { newState: 'success' });
      assert.equal(result.state, 'updated');
      finalized = true;
    }
    return snapshot;
  };
  const reason = new Error('Run cancelled');
  const running = executor.run(dag, { runId: 'run' });
  try {
    await ready;
    finalizeOnRead = true;
    assert.equal(executor.cancelDagRun(dagId, 'run', reason), true);
    await assert.rejects(running, error => error === reason);
    assert.equal(finalized, true);
    assert.equal((await originalRead(dagId, 'run', 'work')).state, 'success');
  } finally {
    executor.cancelDagRun(dagId, 'run', reason);
    await running.catch(() => {});
    await store.close();
  }
});
