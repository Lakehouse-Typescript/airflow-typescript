import assert from 'node:assert/strict';
import test from 'node:test';
import { createSqliteMetadataStore, DAG, LocalExecutor, SchedulerService, task } from '../dist/index.js';
import { DagRunDefinitionChangedError } from '../dist/dag-run-lease.js';

test('scheduler retries an expired run after its definition changes', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const dag = new DAG({ dagId: 'scheduler_timeout', isPausedUponCreation: false, dagRunTimeoutMs: 1000,
    tasks: [task('work', () => 1), task('cleanup', () => 1).asTeardown()] });
  const scheduler = new SchedulerService({ dags: [dag], metadataStore: store, onError: assert.fail });
  const update = store.setDagRunState;
  try {
    await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    const past = new Date(Date.now() - 60_000).toISOString();
    await store.db.updateTable('dag_runs').set({ state: 'running', start_date: past, end_date: null })
      .where('dag_id', '=', dag.dagId).where('run_id', '=', 'run').execute();
    await store.db.updateTable('task_instances').set({ state: 'none', start_date: null, end_date: null })
      .where('dag_id', '=', dag.dagId).where('run_id', '=', 'run').execute();
    let attempts = 0;
    store.setDagRunState = async function (...args) {
      if (args[5]?.timedOut && attempts++ === 0) throw new DagRunDefinitionChangedError();
      return update.apply(this, args);
    };
    await scheduler.runOnce();
    assert.equal((await store.getDagRun(dag.dagId, 'run')).state, 'running');
    await scheduler.runOnce();
    assert.equal((await store.getDagRun(dag.dagId, 'run')).state, 'failed');
    assert.ok((await store.listTaskInstances(dag.dagId, 'run')).every((item) => item.state === 'skipped'));
    assert.equal(attempts, 2);
  } finally {
    store.setDagRunState = update;
    await scheduler.stop();
    await store.close();
  }
});

test('scheduler checks timeouts beyond the first page of running runs', { timeout: 30_000 }, async () => {
  const store = createSqliteMetadataStore(':memory:');
  const dag = new DAG({ dagId: 'timeout_pages', isPausedUponCreation: false, dagRunTimeoutMs: 60_000,
    tasks: [task('work', () => 1)] });
  const scheduler = new SchedulerService({ dags: [dag], metadataStore: store, onError: assert.fail });
  const list = store.listDagRunBatchRecords.bind(store);
  const pages = [];
  const now = new Date();
  try {
    await store.saveDagDefinition(dag.toDefinition());
    const leases = [];
    for (let index = 0; index <= 100; index++) {
      const runId = 'run_' + index;
      const started = index === 100 ? new Date(+now - 120_000) : now;
      await store.createDagRun({
        dagId: dag.dagId, runId, runType: 'manual', state: 'running', queuedAt: started,
        logicalDate: null, partitionKey: null, partitionDate: null, dataIntervalStart: null, dataIntervalEnd: null,
        runAfter: started, startDate: started, endDate: null,
      }, { type: 'dag_run_state', dagId: dag.dagId, runId, state: 'running', timestamp: started }, {});
      leases.push({ dag_id: dag.dagId, run_id: runId, token: 'lease_' + index,
        expires_at: new Date(+now + 300_000).toISOString() });
    }
    await store.db.insertInto('dag_run_execution_leases').values(leases).execute();
    store.listDagRunBatchRecords = async (options, ...args) => {
      const page = await list(options, ...args);
      if (options.cursor !== undefined && options.states?.includes('running')) pages.push(page.items.length);
      return page;
    };
    await scheduler.runOnce(now);
    assert.deepEqual(pages.slice(0, 2), [100, 1]);
    assert.equal((await store.getDagRun(dag.dagId, 'run_99')).state, 'running');
    assert.equal((await store.getDagRun(dag.dagId, 'run_100')).state, 'failed');
  } finally {
    store.listDagRunBatchRecords = list;
    await scheduler.stop();
    await store.close();
  }
});
