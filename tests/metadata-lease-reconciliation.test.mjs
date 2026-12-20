import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import { createPostgresMetadataStore, createSqliteMetadataStore, DAG, LocalExecutor, task } from '../dist/index.js';
import { DagRunDefinitionChangedError, DagRunPausedError } from '../dist/dag-run-lease.js';
import { createManualDagRun } from '../dist/manual-dag-run-service.js';

for (const dialect of ['sqlite', 'postgres']) {
  test(`${dialect} releases a lease when the run has a different state`, {
    skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL,
  }, async () => {
    const store = dialect === 'sqlite' ? createSqliteMetadataStore(':memory:')
      : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
    const dagId = 'lease_state_' + randomUUID();
    const dag = new DAG({ dagId, tasks: [task('work', () => 1)] });
    const leases = () => store.db.selectFrom('dag_run_execution_leases').selectAll()
      .where('dag_id', '=', dagId).where('run_id', '=', 'run').execute();
    try {
      await store.saveDagDefinition(dag.toDefinition());
      const { record } = await createManualDagRun(store, { dagId, runId: 'run', logicalDate: null, triggeredBy: 'cli' });
      assert.equal(await store.claimDagRunExecutionLease(dagId, 'run', 'running'), null);
      assert.deepEqual(await leases(), []);

      const token = await store.claimDagRunExecutionLease(dagId, 'run', 'queued');
      assert.ok(token);
      await store.expireDagRunExecutionLease(dagId, 'run', token);
      assert.equal(await store.claimDagRunExecutionLease(dagId, 'run', 'running', 60_000, true), null);
      assert.deepEqual(await leases(), []);

      const missing = { ...record.dagRun, runId: 'missing', state: 'running' };
      await assert.rejects(store.recordDagRunState(missing, {
        type: 'dag_run_state', dagId, runId: 'missing', state: 'running', timestamp: new Date(),
      }), /was not created before its state update/);
      const stale = { ...record.dagRun, state: 'success' };
      await assert.rejects(store.recordDagRunState(stale, {
        type: 'dag_run_state', dagId, runId: 'run', state: 'success', timestamp: new Date(),
      }, undefined, 'outdated-version'), DagRunDefinitionChangedError);
      assert.equal((await store.getDagRun(dagId, 'run')).state, 'queued');
    } finally {
      try { await store.deleteDagDefinition(dagId); } finally { await store.close(); }
    }
  });

  test(`${dialect} rejects writes from a workload whose task was removed`, {
    skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL,
  }, async () => {
    const store = dialect === 'sqlite' ? createSqliteMetadataStore(':memory:')
      : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
    const dagId = 'stale_work_' + randomUUID();
    const queue = randomUUID();
    const workload = { workloadId: randomUUID(), dagId, runId: 'run', taskId: 'work', mapIndex: -1,
      tryNumber: 1, queue, bundleName: 'bundle', bundleVersion: 'a'.repeat(64), payload: 'work' };
    try {
      await new LocalExecutor({ metadataStore: store }).run(new DAG({ dagId, tasks: [task('work', () => 1)] }),
        { runId: 'run' });
      const instance = await store.getTaskInstance(dagId, 'run', 'work');
      assert.equal(await store.deleteTaskInstance(instance), 'deleted');

      await store.enqueueTaskWorkload(workload);
      const now = new Date();
      assert.ok(await store.claimNextTaskWorkload('worker', queue, now, new Date(+now + 60_000)));
      assert.equal(await store.saveTaskWorkloadXCom(workload.workloadId, 'worker', 'result', 2), 'task_instance_not_found');
      assert.equal(await store.saveTaskWorkloadTaskStateStoreEntry(workload.workloadId, 'worker', 'cursor', 2, null),
        'task_instance_not_found');
      assert.equal(await store.getXCom(dagId, 'run', 'work', 'result', -1), undefined);
      assert.equal(await store.getTaskStateStoreEntry(dagId, 'run', 'work', -1, 'cursor'), null);
    } finally {
      try { await store.deleteDagDefinition(dagId); } finally { await store.close(); }
    }
  });

  test(`${dialect} fences task admission when a scheduled run is paused or its version changes`, {
    skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL,
  }, async () => {
    const store = dialect === 'sqlite' ? createSqliteMetadataStore(':memory:')
      : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
    const dagId = 'admission_' + randomUUID();
    const dag = new DAG({ dagId, isPausedUponCreation: false, tasks: [task('work', () => 1)] });
    const limits = { maxActiveTasks: 2, maxActiveTisPerDag: null, maxActiveTisPerDagRun: null };
    let lease, claim;
    try {
      const previous = await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'previous' });
      const now = new Date();
      await store.createDagRun({ dagId, runId: 'scheduled', runType: 'scheduled', state: 'queued', queuedAt: now,
        logicalDate: null, partitionKey: null, partitionDate: null, dataIntervalStart: null,
        dataIntervalEnd: null, runAfter: now, startDate: null, endDate: null },
      { type: 'dag_run_state', dagId, runId: 'scheduled', state: 'queued', timestamp: now }, {});
      lease = await store.claimDagRunExecutionLease(dagId, 'scheduled', 'queued');
      assert.ok(lease);
      assert.equal(await store.claimQueuedDagRun(dagId, 'scheduled', now, dag.maxActiveRuns, undefined, lease), true);
      const record = await store.getDagRunRecord(dagId, 'scheduled');
      const version = record.dagRun.executionDagVersionId ?? record.dagRun.createdDagVersionId;
      const instance = { ...previous.taskInstances[0], runId: 'scheduled', dagVersionId: version,
        state: 'scheduled', tryNumber: 1, startDate: null, endDate: null, durationMs: null };
      await store.saveTaskInstance(instance);
      const event = (state) => ({ type: 'task_instance_state', dagId, runId: 'scheduled', taskId: 'work',
        state, tryNumber: 1, timestamp: new Date(), error: null });

      await store.setDagSchedulingState(dagId, 'paused');
      await assert.rejects(store.tryClaimTaskSlots(instance, limits, 60_000, lease), DagRunPausedError);
      await assert.rejects(store.recordTaskInstanceState(instance, event('running'), [], undefined, lease, false, version),
        DagRunPausedError);
      await store.setDagSchedulingState(dagId, 'active');
      await assert.rejects(store.recordTaskInstanceState(instance, event('scheduled'), [], undefined, lease, false, 'stale'),
        DagRunDefinitionChangedError);
      await assert.rejects(store.saveTaskInstance(instance, lease, 'stale'), DagRunDefinitionChangedError);
      assert.equal((await store.getTaskInstance(dagId, 'scheduled', 'work')).state, 'scheduled');

      claim = await store.tryClaimTaskSlots(instance, limits, 60_000, lease);
      assert.ok(claim);
      await store.recordTaskInstanceState({ ...instance, state: 'queued' }, event('queued'), [], claim, lease, false, version);
      await store.recordTaskInstanceState({ ...instance, state: 'running' }, event('running'), [], claim, lease, false, version);
      claim = undefined;
      assert.equal((await store.getTaskInstance(dagId, 'scheduled', 'work')).state, 'running');
    } finally {
      try {
        if (claim) await store.releaseTaskSlotClaim(claim);
        if (lease) await store.releaseDagRunExecutionLease(dagId, 'scheduled', lease);
        await store.deleteDagDefinition(dagId);
      } finally { await store.close(); }
    }
  });
}
