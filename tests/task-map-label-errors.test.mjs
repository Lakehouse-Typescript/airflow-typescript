import assert from 'node:assert/strict';
import test from 'node:test';
import { createSqliteMetadataStore, DAG, LocalExecutor, sensor, task } from '../dist/index.js';

test('invalid map labels preserve the original task and sensor failures', async () => {
  const options = { mapIndexTemplate: '{{ "" }}' };
  const tasks = [
    task('work', () => { throw new Error('Task failed first'); }, options).expand({ value: [1] }),
    sensor('sensor', () => { throw new Error('Sensor failed first'); }, { ...options, mode: 'poke' }).expand({ value: [1] }),
    sensor('timeout', () => false, { ...options, mode: 'poke', timeoutMs: 0 }).expand({ value: [1] }),
  ];
  const result = await new LocalExecutor().run(new DAG({ dagId: 'label_failures', tasks }), { runId: 'run' });
  const errors = Object.fromEntries(result.taskInstances.map(({ taskId, error }) => [taskId, error]));
  assert.equal(errors.work.message, 'Task failed first');
  assert.equal(errors.sensor.message, 'Sensor failed first');
  assert.equal(errors.timeout.name, 'SensorTimeoutError');
});

test('a rescheduled sensor keeps its timeout when its map label cannot render', async () => {
  const store = createSqliteMetadataStore(':memory:');
  let pokes = 0;
  const wait = sensor('wait', () => { pokes++; return false; }, {
    mode: 'reschedule', timeoutMs: 40, pokeIntervalMs: 1000, mapIndexTemplate: '{{ "" }}',
  }).expand({ value: [1] });
  try {
    const result = await new LocalExecutor({ metadataStore: store }).run(
      new DAG({ dagId: 'rescheduled_label', tasks: [wait] }), { runId: 'run' });
    assert.equal(pokes, 1);
    assert.equal(result.taskInstances[0].state, 'failed');
    assert.equal(result.taskInstances[0].error.name, 'SensorTimeoutError');
  } finally { await store.close(); }
});
