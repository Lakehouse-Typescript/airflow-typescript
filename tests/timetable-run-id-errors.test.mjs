import assert from 'node:assert/strict';
import test from 'node:test';
import { createSqliteMetadataStore, DAG, registerTimetable, task } from '../dist/index.js';
import { createManualDagRun, ManualDagRunError } from '../dist/manual-dag-run-service.js';

test('manual runs preserve unexpected custom run ID errors', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const failure = new Error('Run ID generator unavailable');
  const timetable = {
    timetableType: 'example.run-id-errors.v1',
    description: 'Custom run IDs',
    periodic: false,
    serialize: () => ({}),
    nextRunInfo: () => null,
    generateRunId: () => { throw failure; },
  };
  registerTimetable(timetable.timetableType, () => timetable);
  const dag = new DAG({ dagId: 'run_id_errors', schedule: timetable, tasks: [task('work', () => 1)] });
  const request = { dagId: dag.dagId, logicalDate: null, triggeredBy: 'cli' };
  try {
    await store.saveDagDefinition(dag.toDefinition());
    await assert.rejects(createManualDagRun(store, request), (error) => error === failure);
    await assert.rejects(createManualDagRun(store, { ...request, runId: 'scheduled__reserved' }),
      (error) => error instanceof ManualDagRunError && error.statusCode === 400);
    const result = await createManualDagRun(store, { ...request, runId: 'explicit' });
    assert.equal(result.record.dagRun.runId, 'explicit');
  } finally { await store.close(); }
});
