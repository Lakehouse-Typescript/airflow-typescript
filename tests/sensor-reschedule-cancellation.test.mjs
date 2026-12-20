import assert from 'node:assert/strict';
import test from 'node:test';
import { createSqliteMetadataStore, DAG, LocalExecutor, sensor } from '../dist/index.js';

test('cancelling a sensor as it returns to scheduled prevents another poke', { timeout: 15_000 }, async () => {
  const store = createSqliteMetadataStore(':memory:');
  let pokes = 0, rescheduled = false, cancelled = false;
  const dag = new DAG({ dagId: 'cancel_reschedule', tasks: [sensor('wait', () => { pokes++; return false; }, {
    mode: 'reschedule', pokeIntervalMs: 1, timeoutMs: 60_000,
  })] });
  const executor = new LocalExecutor({ metadataStore: store });
  const reason = new Error('Run cancelled during rescheduling');
  const recordState = store.recordTaskInstanceState.bind(store);
  store.recordTaskInstanceState = async (...args) => {
    const result = await recordState(...args);
    const state = args[1].state;
    if (state === 'up_for_reschedule') rescheduled = true;
    if (state === 'scheduled' && rescheduled && !cancelled) {
      cancelled = executor.cancelDagRun(dag.dagId, 'run', reason);
    }
    return result;
  };
  try {
    await assert.rejects(executor.run(dag, { runId: 'run' }), error => error === reason);
    assert.equal(cancelled, true);
    assert.equal(pokes, 1);
    assert.equal((await store.getTaskInstance(dag.dagId, 'run', 'wait')).state, 'skipped');
  } finally { await store.close(); }
});
