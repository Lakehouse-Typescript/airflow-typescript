import assert from 'node:assert/strict';
import test from 'node:test';
import { DAG, LocalExecutor, sensor } from '../dist/index.js';

test('a blocking sensor poke still observes its execution timeout', async () => {
  let calls = 0;
  const wait = sensor('wait', () => {
    calls++;
    const until = performance.now() + 500;
    while (performance.now() < until) {}
    return false;
  }, { mode: 'poke', executionTimeoutMs: 250, timeoutMs: 5000, pokeIntervalMs: 10 });
  const result = await new LocalExecutor().run(new DAG({ dagId: 'blocking_sensor', tasks: [wait] }));
  assert.equal(calls, 1);
  assert.equal(result.taskInstances[0].state, 'failed');
  assert.equal(result.taskInstances[0].error.name, 'TaskExecutionTimeoutError');
});
