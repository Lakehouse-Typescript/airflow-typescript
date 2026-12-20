import assert from 'node:assert/strict';
import { setTimeout as delay } from 'node:timers/promises';
import test from 'node:test';
import { createSqliteMetadataStore, DAG, LocalExecutor, task, TriggererService, TriggerRegistry } from '../dist/index.js';
import { externalTaskTrigger } from '../dist/external-task-trigger.js';

test('deferred external task triggers read persisted states and report unknown triggers', {
  timeout: 15_000,
}, async () => {
  const store = createSqliteMetadataStore(':memory:');
  const logicalDate = new Date('2026-01-01T00:00:00Z');
  const upstream = new DAG({ dagId: 'external_source', tasks: [task('ready', () => 1)] });
  const query = { dagId: upstream.dagId, logicalDates: [logicalDate.toISOString()], taskIds: ['ready'] };
  const criteria = { allowedStates: ['success'], failedStates: ['failed'], skippedStates: ['skipped'], checkExistence: true };
  const downstream = new DAG({ dagId: 'external_consumer', tasks: [
    task('wait', ({ defer }) => defer(externalTaskTrigger(query, criteria, 1))),
    task('unknown', ({ defer }) => defer({ type: 'unregistered', args: {} })),
  ] });
  const triggerer = new TriggererService({ metadataStore: store, triggerRegistry: new TriggerRegistry() });
  const originalError = console.error;
  const reports = [];
  console.error = (...args) => reports.push(args.join(' '));
  try {
    const executor = new LocalExecutor({ metadataStore: store });
    await executor.run(upstream, { runId: 'source', logicalDate });
    await executor.run(downstream, { runId: 'consumer', logicalDate });
    await triggerer.runOnce();
    let rows = [];
    const deadline = Date.now() + 10_000;
    do {
      rows = await store.db.selectFrom('task_triggers').selectAll().where('dag_id', '=', downstream.dagId).execute();
      if (rows.length === 2 && rows.every((row) => ['fired', 'failed'].includes(row.state))) break;
      await delay(10);
    } while (Date.now() < deadline);
    const wait = rows.find((row) => row.task_id === 'wait');
    const unknown = rows.find((row) => row.task_id === 'unknown');
    assert.equal(wait?.state, 'fired');
    assert.deepEqual(JSON.parse(wait.event_json).value, {
      type: 'airflow_typescript.external_task_sensor', status: 'success', runIds: ['source'],
    });
    assert.equal(unknown?.state, 'failed');
    assert.ok(reports.some((message) => /Triggerer error.*unregistered/.test(message)));
  } finally {
    await triggerer.stop();
    console.error = originalError;
    await store.close();
  }
});
