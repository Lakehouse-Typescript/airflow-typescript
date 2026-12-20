import assert from 'node:assert/strict';
import test from 'node:test';
import { createSqliteMetadataStore, DAG, LocalExecutor, RetryAction, RetryDecision, TaskInstanceLostError, task } from '../dist/index.js';

test('interrupted recovery reloads changed context and dispatches policies and callbacks', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const events = [];
  const first = task('first', () => 1, { retries: 1, retryPolicy: { evaluate() { assert.fail('use the runner policy'); } },
    onRetryCallback: (context) => { events.push('retry'); context.xcom.push('notice', 'retry'); } });
  const second = task('second', () => 2, {
    onFailureCallback: (context) => { events.push('failure'); context.xcom.push('notice', 'failure'); },
  });
  const plain = task('plain', () => 3);
  const dag = new DAG({ dagId: 'recovery_context', tasks: [first, second, plain] });
  let lease;
  try {
    await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    await store.db.updateTable('dag_runs').set({ state: 'running', end_date: null })
      .where('dag_id', '=', dag.dagId).where('run_id', '=', 'run').execute();
    lease = await store.claimDagRunExecutionLease(dag.dagId, 'run', 'running');
    assert.ok(lease);
    const record = await store.getDagRunRecord(dag.dagId, 'run');
    const instances = await store.listTaskInstances(dag.dagId, 'run');
    const instance = (id) => ({ ...instances.find((item) => item.taskId === id), state: 'running', tryNumber: 1, maxTries: 2 });
    const runner = { async run() {}, async runRetryPolicy(work, error, attempt, max, context, signal, name) {
      assert.equal(work.taskId, 'first');
      assert.ok(error instanceof TaskInstanceLostError);
      assert.deepEqual([attempt, max, context.taskId, name], [1, 2, 'first', 'LocalExecutor']);
      assert.equal(signal.aborted, false);
      events.push('policy');
      return RetryDecision.retry({ delayMs: 0 });
    } };
    const executor = new LocalExecutor({ metadataStore: store, taskRunner: runner });
    const signal = new AbortController().signal;
    const read = store.listTaskInstances.bind(store);
    let reads = 0;
    let fail = true;
    store.listTaskInstances = async (...args) => {
      reads++;
      if (fail) { fail = false; throw new Error('temporary read failure'); }
      return read(...args);
    };
    const prepare = executor.createInterruptedTaskRecovery(dag, record, lease, signal);
    await assert.rejects(prepare(instance('second')), /temporary read failure/);
    const secondRecovery = await prepare(instance('second'));
    assert.equal(secondRecovery.decision.action, RetryAction.DEFAULT);
    await prepare(instance('second'));
    assert.equal(reads, 2);
    await secondRecovery.notify(instance('second'), 'failure');
    assert.equal(await store.getXCom(dag.dagId, 'run', 'second', 'notice'), 'failure');
    const firstRecovery = await prepare(instance('first'));
    assert.equal(firstRecovery.decision.action, RetryAction.RETRY);
    await firstRecovery.notify(instance('first'), 'retry');
    assert.equal(await store.getXCom(dag.dagId, 'run', 'first', 'notice'), 'retry');
    assert.equal(reads, 3);
    assert.deepEqual(events, ['failure', 'policy', 'retry']);
    const plainRecovery = await prepare(instance('plain'));
    assert.equal(plainRecovery.decision.action, RetryAction.DEFAULT);
    await plainRecovery.notify(instance('plain'), 'retry');
    const missing = { ...instance('plain'), taskId: 'missing' };
    const missingRecovery = await prepare(missing);
    assert.equal(missingRecovery.decision.action, RetryAction.FAIL);
    await missingRecovery.notify(missing, 'failure');
    await assert.rejects(prepare({ ...instance('plain'), runId: 'other' }), /does not belong/);
    await assert.rejects(executor.prepareInterruptedTaskRecovery(dag, record, instance('first'), lease,
      AbortSignal.abort(new Error('cancelled'))), /cancelled/);
    const unavailable = await new LocalExecutor().prepareInterruptedTaskRecovery(dag, record, instance('first'), lease, signal);
    assert.equal(unavailable.decision.action, RetryAction.FAIL);
    await unavailable.notify(instance('first'), 'failure');
    assert.deepEqual(events, ['failure', 'policy', 'retry']);
  } finally {
    if (lease) await store.releaseDagRunExecutionLease(dag.dagId, 'run', lease);
    await store.close();
  }
});
