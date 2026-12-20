import assert from 'node:assert/strict';
import test from 'node:test';
import { Asset, DAG, task } from '../dist/index.js';
import { deserializeDAGDefinition } from '../dist/dag-serialization.js';

test('DAG definitions round-trip with time and asset schedules', () => {
  for (const schedule of [null, '@daily', new Asset('s3://orders/daily')]) {
    const dag = new DAG({ dagId: 'round_trip', schedule, tasks: [task('work', () => 1)] });
    const definition = dag.toDefinition();
    const restored = deserializeDAGDefinition(definition).toDefinition();
    const { schedule: _originalSchedule, scheduleDescription: _originalDescription, ...expected } = definition;
    const { schedule: _restoredSchedule, scheduleDescription: _restoredDescription, ...actual } = restored;
    assert.deepEqual(JSON.parse(JSON.stringify(actual)), JSON.parse(JSON.stringify(expected)));
  }
});
