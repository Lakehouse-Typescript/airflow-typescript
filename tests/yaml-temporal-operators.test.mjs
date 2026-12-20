import assert from 'node:assert/strict';
import test from 'node:test';
import { createSqliteMetadataStore, LocalExecutor, parseYamlDags } from '../dist/index.js';
import { mightContainYamlDag } from '../dist/yaml-dag.js';

test('YAML temporal sensors and latest-only operators execute with their configured options', async () => {
  const document = {
    $schema: 'https://airflow.apache.org/schemas/dag/2026-10-30.json',
    dag_id: 'yaml_temporal', timezone: 'UTC',
    tasks: [
      { id: 'date', uses: 'DateTimeSensor', with: { target_time: '2000-01-01T00:00:00Z', deferrable: false } },
      { id: 'time', uses: 'TimeSensor', with: { target_time: '00:00', deferrable: false } },
      { id: 'delta', uses: 'TimeDeltaSensor', with: { delta: '-1', deferrable: false } },
      { id: 'wait', uses: 'WaitSensor', with: { time_to_wait: 0, deferrable: false } },
      { id: 'latest', uses: 'LatestOnlyOperator' },
      { id: 'future', uses: 'DateTimeSensorAsync', with: { target_time: '2099-01-01T00:00:00Z' } },
    ],
  };
  const source = JSON.stringify(document);
  assert.equal(mightContainYamlDag(Buffer.from(source)), true);
  assert.equal(mightContainYamlDag(Buffer.from('ordinary: document')), false);
  const [dag] = parseYamlDags('/tmp/temporal.yaml', source);
  const store = createSqliteMetadataStore(':memory:');
  try {
    const result = await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    const states = Object.fromEntries(result.taskInstances.map(({ taskId, state }) => [taskId, state]));
    assert.deepEqual(states, { date: 'success', time: 'success', delta: 'success', wait: 'success',
      latest: 'success', future: 'deferred' }, JSON.stringify(result.taskInstances));
  } finally { await store.close(); }
});
