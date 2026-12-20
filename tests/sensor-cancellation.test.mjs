import assert from 'node:assert/strict';
import { setTimeout as delay } from 'node:timers/promises';
import test from 'node:test';
import { createSqliteMetadataStore, DAG, LocalExecutor, sensor } from '../dist/index.js';

async function until(predicate) {
  const deadline = Date.now() + 15_000;
  while (Date.now() < deadline) {
    if (await predicate()) return;
    await delay(10);
  }
  throw new Error('Sensor did not reach the expected state.');
}

for (const mode of ['poke', 'reschedule']) {
  test(`${mode} sensors stop when the DAG run is cancelled`, { timeout: 30_000 }, async () => {
    const store = createSqliteMetadataStore(':memory:');
    let calls = 0, callbacks = 0;
    const dag = new DAG({ dagId: 'cancel_sensor', tasks: [sensor('wait', () => {
      calls++;
      return mode === 'poke' ? new Promise(() => {}) : false;
    }, { mode, pokeIntervalMs: 60_000, timeoutMs: 120_000, retries: 2,
      onFailureCallback: () => { callbacks++; }, onRetryCallback: () => { callbacks++; } })] });
    const executor = new LocalExecutor({ metadataStore: store });
    const reason = new Error('Run cancelled');
    const running = executor.run(dag, { runId: 'run' });
    try {
      await until(async () => calls === 1 && (await store.getTaskInstance(dag.dagId, 'run', 'wait'))?.state ===
        (mode === 'poke' ? 'running' : 'up_for_reschedule'));
      assert.equal(executor.cancelDagRun(dag.dagId, 'run', reason), true);
      await assert.rejects(running, (error) => error === reason);
      assert.equal((await store.getTaskInstance(dag.dagId, 'run', 'wait')).state, 'skipped');
      assert.equal(calls, 1);
      assert.equal(callbacks, 0);
    } finally {
      executor.cancelDagRun(dag.dagId, 'run', reason);
      await running.catch(() => {});
      await store.close();
    }
  });
}

for (const mode of ['poke', 'reschedule']) {
  test(`${mode} sensors keep an externally finalized result when the run is cancelled`, {
    timeout: 15_000,
  }, async () => {
    const store = createSqliteMetadataStore(':memory:');
    let calls = 0;
    const dag = new DAG({ dagId: 'finalized_sensor_' + mode, tasks: [sensor('wait', () => {
      calls++;
      return mode === 'poke' ? new Promise(() => {}) : false;
    }, { mode, pokeIntervalMs: 60_000, timeoutMs: 120_000 })] });
    const executor = new LocalExecutor({ metadataStore: store });
    const reason = new Error('Run cancelled');
    const running = executor.run(dag, { runId: 'run' });
    try {
      await until(async () => calls === 1 && (await store.getTaskInstance(dag.dagId, 'run', 'wait'))?.state ===
        (mode === 'poke' ? 'running' : 'up_for_reschedule'));
      const instance = await store.getTaskInstance(dag.dagId, 'run', 'wait');
      assert.equal((await store.patchTaskInstances([], [instance], { newState: 'success' })).state, 'updated');
      assert.equal(executor.cancelDagRun(dag.dagId, 'run', reason), true);
      await assert.rejects(running, (error) => error === reason);
      assert.equal((await store.getTaskInstance(dag.dagId, 'run', 'wait')).state, 'success');
      assert.equal(calls, 1);
    } finally {
      executor.cancelDagRun(dag.dagId, 'run', reason);
      await running.catch(() => {});
      await store.close();
    }
  });
}
