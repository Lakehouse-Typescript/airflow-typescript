import assert from 'node:assert/strict';
import { setTimeout as delay } from 'node:timers/promises';
import test from 'node:test';
import { createSqliteMetadataStore, DAG, LocalExecutor, sensor, task } from '../dist/index.js';

for (const softFail of [false, true]) {
  test(`rescheduled sensors time out while waiting for a pool slot (softFail: ${softFail})`, {
    timeout: 15_000,
  }, async () => {
    const store = createSqliteMetadataStore(':memory:');
    const executor = new LocalExecutor({ metadataStore: store });
    let release, markStarted, pokes = 0, skipped = 0;
    const started = new Promise((resolve) => { markStarted = resolve; });
    const hold = new Promise((resolve) => { release = resolve; });
    const dag = new DAG({ dagId: 'sensor_pool_timeout', tasks: [
      sensor('wait', () => { pokes++; return false; }, { pool: 'serial', priorityWeight: 100,
        mode: 'reschedule', pokeIntervalMs: 10, timeoutMs: 600, softFail,
        onSkippedCallback: () => { skipped++; } }),
      task('block', async () => { markStarted(); await hold; }, { pool: 'serial', priorityWeight: 1 }),
    ] });
    let running;
    try {
      await store.tryCreatePool({ poolName: 'serial', slots: 1, description: null, includeDeferred: false });
      running = executor.run(dag, { runId: 'run' });
      await started;
      const deadline = Date.now() + 5_000;
      while ((await store.getTaskInstance(dag.dagId, 'run', 'wait'))?.state !== 'scheduled' && Date.now() < deadline) {
        await delay(10);
      }
      assert.equal((await store.getTaskInstance(dag.dagId, 'run', 'wait')).state, 'scheduled');
      await delay(650);
      release();
      const result = await running;
      const wait = result.taskInstances.find((instance) => instance.taskId === 'wait');
      assert.equal(wait.state, softFail ? 'skipped' : 'failed');
      if (!softFail) assert.equal(wait.error.name, 'SensorTimeoutError');
      assert.equal(pokes, 1);
      assert.equal(skipped, Number(softFail));
      assert.equal(result.taskInstances.find((instance) => instance.taskId === 'block').state, 'success');
    } finally {
      release();
      executor.cancelDagRun(dag.dagId, 'run');
      await running?.catch(() => {});
      await store.close();
    }
  });
}
