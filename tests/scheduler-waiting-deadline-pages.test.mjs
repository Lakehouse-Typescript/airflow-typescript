import assert from 'node:assert/strict';
import test from 'node:test';
import {
  createSqliteMetadataStore, DAG, DeadlineAlert, DeadlineReference, SchedulerService, SyncCallback, task,
} from '../dist/index.js';
import { createManualDagRun } from '../dist/manual-dag-run-service.js';

test('waiting deadline sweeps finish their snapshot before including new runs', { timeout: 120_000 }, async () => {
  const store = createSqliteMetadataStore(':memory:');
  const dag = new DAG({ dagId: 'waiting_pages', isPausedUponCreation: false, tasks: [task('work', () => 1)],
    deadline: [new DeadlineAlert({ name: 'average', reference: DeadlineReference.AVERAGE_RUNTIME({ maxRuns: 1 }),
      intervalMs: 0, callback: new SyncCallback(() => assert.fail('No successful history is available.')) })] });
  const errors = [];
  const scheduler = new SchedulerService({ dags: [dag], metadataStore: store, onError: (error) => errors.push(error) });
  try {
    await store.saveDagDefinition(dag.toDefinition());
    await createManualDagRun(store, { dagId: dag.dagId, runId: 'base', logicalDate: null, triggeredBy: 'cli' });
    await store.planDagRunDeadlines(dag.dagId, 'base', new Date(), [{ name: 'average',
      reference: dag.deadline[0].reference, intervalMs: 0, callbackKind: 'sync', queue: null,
      deadlineAt: null, state: 'waiting' }]);
    const timestamp = new Date().toISOString();
    await store.db.updateTable('dag_runs').set({ state: 'failed', start_date: timestamp, end_date: timestamp })
      .where('dag_id', '=', dag.dagId).where('run_id', '=', 'base').execute();
    const { id: _id, ...run } = await store.db.selectFrom('dag_runs').selectAll()
      .where('dag_id', '=', dag.dagId).where('run_id', '=', 'base').executeTakeFirstOrThrow();
    const deadline = await store.db.selectFrom('dag_run_deadlines').selectAll()
      .where('dag_id', '=', dag.dagId).where('run_id', '=', 'base').executeTakeFirstOrThrow();
    const addRuns = async (names) => {
      for (let offset = 0; offset < names.length; offset += 25) {
        const batch = names.slice(offset, offset + 25);
        await store.db.transaction().execute(async (transaction) => {
          await transaction.insertInto('dag_runs').values(batch.map((runId) => ({ ...run, run_id: runId }))).execute();
          await transaction.insertInto('dag_run_deadlines')
            .values(batch.map((runId) => ({ ...deadline, run_id: runId }))).execute();
          await transaction.insertInto('dag_run_deadline_plans')
            .values(batch.map((runId) => ({ dag_id: dag.dagId, run_id: runId, planned_at: timestamp }))).execute();
        });
      }
    };
    await addRuns(Array.from({ length: 501 }, (_, index) => `run_${String(index).padStart(3, '0')}`));
    const waiting = async () => (await store.db.selectFrom('dag_run_deadlines').select('run_id')
      .where('dag_id', '=', dag.dagId).where('state', '=', 'waiting').orderBy('run_id').execute()).map((row) => row.run_id);
    await scheduler.runOnce();
    assert.deepEqual(await waiting(), ['run_499', 'run_500']);
    await addRuns(['newer']);
    await scheduler.runOnce();
    assert.deepEqual(await waiting(), ['newer']);
    await scheduler.runOnce();
    assert.deepEqual(await waiting(), []);
    assert.deepEqual(errors, []);
  } finally {
    await scheduler.stop();
    await store.close();
  }
});
