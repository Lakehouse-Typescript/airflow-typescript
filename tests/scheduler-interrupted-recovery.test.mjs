import assert from 'node:assert/strict';
import { setTimeout as delay } from 'node:timers/promises';
import test from 'node:test';
import { createSqliteMetadataStore, DAG, LocalExecutor, RetryDecision, SchedulerService, task } from '../dist/index.js';

test('scheduler recovers queued and interrupted tasks using the retry policy', { timeout: 60_000 }, async () => {
  for (const scenario of ['queued', 'reschedule', 'limit', 'fail']) {
    const store = createSqliteMetadataStore(':memory:');
    let executions = 0, decisions = 0;
    const policy = { evaluate() {
      decisions++;
      if (scenario === 'fail') return RetryDecision.fail('Stop');
      return RetryDecision.reschedule({ delayMs: 0, maxReschedules: scenario === 'limit' ? 1 : 3, reason: 'Wait' });
    } };
    const dag = new DAG({ dagId: 'recover_' + scenario, isPausedUponCreation: false,
      tasks: [task('work', () => ++executions, { retries: 1, retryDelayMs: 0, retryPolicy: policy })] });
    const errors = [];
    const scheduler = new SchedulerService({ dags: [dag], metadataStore: store, onError: (error) => errors.push(error) });
    const states = [];
    const recordState = store.recordTaskInstanceState;
    const recordRetry = store.recordTaskInstanceRetry;
    try {
      await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
      const past = new Date(Date.now() - 60_000).toISOString();
      await store.db.updateTable('dag_runs').set({ state: 'running', start_date: past, end_date: null })
        .where('dag_id', '=', dag.dagId).where('run_id', '=', 'run').execute();
      await store.db.updateTable('task_instances').set({ state: scenario === 'queued' ? 'queued' : 'running',
        start_date: past, end_date: null, reschedule_count: scenario === 'limit' ? 1 : 0,
        reschedule_started_at: scenario === 'limit' ? past : null })
        .where('dag_id', '=', dag.dagId).where('run_id', '=', 'run').execute();
      const lease = await store.claimDagRunExecutionLease(dag.dagId, 'run', 'running');
      assert.ok(lease);
      await store.expireDagRunExecutionLease(dag.dagId, 'run', lease);
      store.recordTaskInstanceState = async function (instance, ...args) {
        states.push(instance.state);
        return recordState.call(this, instance, ...args);
      };
      store.recordTaskInstanceRetry = async function (failed, event, retry, ...args) {
        states.push(retry.state);
        return recordRetry.call(this, failed, event, retry, ...args);
      };
      await scheduler.runOnce();
      const deadline = Date.now() + 15_000;
      let run;
      do {
        run = await store.getDagRun(dag.dagId, 'run');
        if (run.state === 'success' || run.state === 'failed') break;
        await delay(10);
      } while (Date.now() < deadline);
      assert.equal(run.state, scenario === 'fail' ? 'failed' : 'success', scenario + ': ' + errors);
      assert.equal(executions, scenario === 'fail' ? 1 : 2, scenario);
      assert.equal(decisions, scenario === 'queued' ? 0 : 1, scenario);
      assert.ok(states.includes({ queued: 'scheduled', reschedule: 'up_for_reschedule',
        limit: 'up_for_retry', fail: 'failed' }[scenario]), scenario + ': ' + states);
      assert.deepEqual(errors, []);
    } finally {
      await scheduler.stop();
      await store.close();
    }
  }
});

for (const retry of [false, true]) {
  test(`interrupted tasks notify their ${retry ? 'retry' : 'failure'} callback`, { timeout: 30_000 }, async () => {
    const store = createSqliteMetadataStore(':memory:');
    const notifications = [], errors = [];
    let executions = 0;
    const notify = (context) => {
      notifications.push({ state: context.taskInstance.state, attempt: context.tryNumber });
      context.xcom.push('recovery', context.taskInstance.state);
    };
    const dag = new DAG({ dagId: 'notify_recovery_' + retry, isPausedUponCreation: false, tasks: [
      task('work', () => ++executions, { retries: 1, retryDelayMs: 0,
        retryPolicy: { evaluate: () => retry ? RetryDecision.retry({ delayMs: 0 }) : RetryDecision.fail('Stop') },
        onRetryCallback: notify, onFailureCallback: notify }),
    ] });
    const scheduler = new SchedulerService({ dags: [dag], metadataStore: store,
      onError: (error) => errors.push(error) });
    try {
      await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
      await store.db.updateTable('dag_runs').set({ state: 'running', end_date: null })
        .where('dag_id', '=', dag.dagId).where('run_id', '=', 'run').execute();
      await store.db.updateTable('task_instances').set({ state: 'running', end_date: null })
        .where('dag_id', '=', dag.dagId).where('run_id', '=', 'run').execute();
      const lease = await store.claimDagRunExecutionLease(dag.dagId, 'run', 'running');
      assert.ok(lease);
      await store.expireDagRunExecutionLease(dag.dagId, 'run', lease);
      await scheduler.runOnce();
      const deadline = Date.now() + 15_000;
      let run;
      do {
        run = await store.getDagRun(dag.dagId, 'run');
        if (['success', 'failed'].includes(run.state)) break;
        await delay(10);
      } while (Date.now() < deadline);
      assert.equal(run.state, retry ? 'success' : 'failed');
      assert.deepEqual(notifications, [{ state: retry ? 'up_for_retry' : 'failed', attempt: retry ? 2 : 1 }]);
      assert.equal(executions, retry ? 2 : 1);
      assert.deepEqual(errors, []);
      if (!retry) assert.equal(await store.getXCom(dag.dagId, 'run', 'work', 'recovery'), 'failed');
    } finally {
      await scheduler.stop();
      await store.close();
    }
  });
}
