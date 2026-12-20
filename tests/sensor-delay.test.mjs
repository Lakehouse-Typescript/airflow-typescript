import assert from 'node:assert/strict';
import test from 'node:test';
import { createSqliteMetadataStore, DAG, LocalExecutor, sensor } from '../dist/index.js';
import { computeSensorDelayMs } from '../dist/sensor-delay.js';

const options = {
  pokeIntervalMs: 60_000, timeoutMs: 10_000_000, mode: 'poke',
  softFail: false, exponentialBackoff: true, maxWaitMs: null,
};
const context = { dagId: 'dag', taskId: 'wait_a', startedAt: 1_700_000_000_000, elapsedMs: 0, pokeCount: 1 };

test('exponential sensor delays use repeatable task-specific jitter', () => {
  assert.deepEqual([1, 2, 3, 4, 5].map((pokeCount) =>
    computeSensorDelayMs(options, { ...context, pokeCount })), [40364, 106419, 196510, 402184, 870808]);
  assert.equal(computeSensorDelayMs(options, { ...context, taskId: 'wait_b' }), 41174);
  assert.equal(computeSensorDelayMs({ ...options, maxWaitMs: 1000 }, context), 1000);
  assert.equal(computeSensorDelayMs(options, { ...context, elapsedMs: options.timeoutMs - 15 }), 15);
  assert.equal(computeSensorDelayMs({ ...options, exponentialBackoff: false, maxWaitMs: 1000 }, context), 60000);
});

test('rescheduled sensors estimate their stage from elapsed time', () => {
  const reschedule = { ...options, mode: 'reschedule' };
  assert.equal(computeSensorDelayMs(reschedule, { ...context, pokeCount: 9 }), 40364);
  assert.equal(computeSensorDelayMs(reschedule, { ...context, elapsedMs: 40363 }), 40364);
  assert.equal(computeSensorDelayMs(reschedule, { ...context, elapsedMs: 40364 }), 106419);
  assert.equal(computeSensorDelayMs(reschedule, { ...context, elapsedMs: 146783 }), 196510);
});

for (const mode of ['poke', 'reschedule']) {
  test(`${mode} sensors complete with exponential backoff`, async () => {
    const store = createSqliteMetadataStore(':memory:');
    let calls = 0;
    try {
      const dag = new DAG({ dagId: 'sensor_delay', tasks: [sensor('wait', () => ++calls >= 3, {
        mode, exponentialBackoff: true, pokeIntervalMs: 20, maxWaitMs: 15, timeoutMs: 5000,
      })] });
      const result = await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
      assert.equal(result.dagRun.state, 'success');
      assert.equal(calls, 3);
    } finally {
      await store.close();
    }
  });
}
