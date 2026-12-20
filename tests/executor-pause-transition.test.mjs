import assert from 'node:assert/strict';
import test from 'node:test';
import { createSqliteMetadataStore, DAG, LocalExecutor, sensor, task } from '../dist/index.js';
import { DagRunPausedError } from '../dist/dag-run-lease.js';

for (const kind of ['task', 'sensor']) {
  for (const transition of ['queued', 'running']) {
    test(`${kind} resumes when its ${transition} transition is paused`, { timeout: 15_000 }, async () => {
      const store = createSqliteMetadataStore(':memory:');
      const executor = new LocalExecutor({ metadataStore: store });
      const record = store.recordTaskInstanceState;
      let calls = 0, paused = false, lease;
      const work = () => { calls++; return true; };
      const dag = new DAG({ dagId: 'pause_transition', isPausedUponCreation: false,
        tasks: [kind === 'task' ? task('work', work) : sensor('work', work)] });
      store.recordTaskInstanceState = async function (...args) {
        if (!paused && args[1].state === transition) {
          paused = true;
          await store.setDagSchedulingState(dag.dagId, 'paused');
          throw new DagRunPausedError();
        }
        return await record.apply(this, args);
      };
      try {
        await store.saveDagDefinition(dag.toDefinition());
        const now = new Date();
        await store.createDagRun({ dagId: dag.dagId, runId: 'run', runType: 'scheduled', state: 'queued', queuedAt: now,
          logicalDate: null, partitionKey: null, partitionDate: null, dataIntervalStart: null, dataIntervalEnd: null,
          runAfter: now, startDate: null, endDate: null },
        { type: 'dag_run_state', dagId: dag.dagId, runId: 'run', state: 'queued', timestamp: now }, {});
        lease = await store.claimDagRunExecutionLease(dag.dagId, 'run', 'queued');
        assert.ok(lease);
        assert.equal(await store.claimQueuedDagRun(dag.dagId, 'run', now, dag.maxActiveRuns, undefined, lease), true);
        await assert.rejects(executor.runClaimed(dag, await store.getDagRunRecord(dag.dagId, 'run'), now, lease),
          DagRunPausedError);
        assert.equal(paused, true);
        assert.equal(calls, 0);
        assert.deepEqual(await store.db.selectFrom('task_slot_claims').selectAll().execute(), []);
        await store.setDagSchedulingState(dag.dagId, 'active');
        const resumed = await executor.resumePersisted(dag, await store.getDagRunRecord(dag.dagId, 'run'), [], lease);
        assert.equal(resumed.dagRun.state, 'success');
        assert.equal(resumed.taskInstances[0].tryNumber, 1);
        assert.equal(calls, 1);
      } finally {
        store.recordTaskInstanceState = record;
        if (lease) await store.releaseDagRunExecutionLease(dag.dagId, 'run', lease);
        await store.close();
      }
    });
  }
}

for (const kind of ['task', 'sensor']) {
  test(`${kind} resumes when a pause arrives just after its queue transition`, { timeout: 15_000 }, async () => {
    const store = createSqliteMetadataStore(':memory:');
    const executor = new LocalExecutor({ metadataStore: store });
    const record = store.recordTaskInstanceState.bind(store);
    let calls = 0, paused = false;
    const work = () => { calls++; return true; };
    const dag = new DAG({ dagId: 'pause_after_queue', isPausedUponCreation: false,
      tasks: [kind === 'task' ? task('work', work) : sensor('work', work)] });
    store.recordTaskInstanceState = async (...args) => {
      const result = await record(...args);
      if (!paused && args[1].state === 'queued') {
        paused = true;
        await store.setDagSchedulingState(dag.dagId, 'paused');
        assert.equal(executor.cancelDagRun(dag.dagId, 'run', new DagRunPausedError()), true);
      }
      return result;
    };
    try {
      await assert.rejects(executor.run(dag, { runId: 'run' }), DagRunPausedError);
      assert.equal(paused, true);
      assert.equal(calls, 0);
      assert.deepEqual(await store.db.selectFrom('task_slot_claims').selectAll().execute(), []);
      await store.setDagSchedulingState(dag.dagId, 'active');
      const resumed = await executor.resumePersisted(dag, await store.getDagRunRecord(dag.dagId, 'run'), []);
      assert.equal(resumed.dagRun.state, 'success');
      assert.equal(calls, 1);
    } finally {
      store.recordTaskInstanceState = record;
      await store.close();
    }
  });
}

test('a sensor resumes after pausing its reschedule transition', { timeout: 15_000 }, async () => {
    const store = createSqliteMetadataStore(':memory:');
    const executor = new LocalExecutor({ metadataStore: store });
    const record = store.recordTaskInstanceState;
    let calls = 0, paused = false, lease;
    const dag = new DAG({ dagId: 'pause_reschedule', isPausedUponCreation: false,
      tasks: [sensor('wait', () => ++calls > 1, { mode: 'reschedule', pokeIntervalMs: 1, timeoutMs: 10_000 })] });
    store.recordTaskInstanceState = async function (...args) {
      if (!paused && calls > 0 && args[1].state === 'scheduled') {
        paused = true;
        await store.setDagSchedulingState(dag.dagId, 'paused');
        throw new DagRunPausedError();
      }
      return await record.apply(this, args);
    };
    try {
      await store.saveDagDefinition(dag.toDefinition());
      const now = new Date();
      await store.createDagRun({ dagId: dag.dagId, runId: 'run', runType: 'scheduled', state: 'queued', queuedAt: now,
        logicalDate: null, partitionKey: null, partitionDate: null, dataIntervalStart: null, dataIntervalEnd: null,
        runAfter: now, startDate: null, endDate: null },
      { type: 'dag_run_state', dagId: dag.dagId, runId: 'run', state: 'queued', timestamp: now }, {});
      lease = await store.claimDagRunExecutionLease(dag.dagId, 'run', 'queued');
      assert.ok(lease);
      assert.equal(await store.claimQueuedDagRun(dag.dagId, 'run', now, dag.maxActiveRuns, undefined, lease), true);
      await assert.rejects(executor.runClaimed(dag, await store.getDagRunRecord(dag.dagId, 'run'), now, lease),
        DagRunPausedError);
      assert.equal(paused, true);
      assert.equal(calls, 1);
      assert.deepEqual(await store.db.selectFrom('task_slot_claims').selectAll().execute(), []);
      await store.setDagSchedulingState(dag.dagId, 'active');
      const resumed = await executor.resumePersisted(dag, await store.getDagRunRecord(dag.dagId, 'run'), [], lease);
      assert.equal(resumed.dagRun.state, 'success');
      assert.equal(calls, 2);
    } finally {
      store.recordTaskInstanceState = record;
      if (lease) await store.releaseDagRunExecutionLease(dag.dagId, 'run', lease);
      await store.close();
    }
});
