import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { CompiledQuery } from 'kysely';
import test from 'node:test';
import { createSqliteMetadataStore, DAG, LocalExecutor, task } from '../dist/index.js';

test('claims leave queued work unchanged when a conditional write is rejected', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const sql = (statement) => store.db.executeQuery(CompiledQuery.raw(statement));
  const now = new Date();
  const expires = new Date(+now + 60_000);
  const dag = new DAG({ dagId: 'claim_conflicts', isPausedUponCreation: false, tasks: [
    task('work', () => 1),
    task('review', ({ requestInput }) => requestInput({ subject: 'Review', options: ['yes', 'no'] })),
  ] });
  const rejectUpdate = async (table, condition = '1') => {
    await sql(`CREATE TEMP TRIGGER skip_update BEFORE UPDATE ON ${table}
      WHEN ${condition} BEGIN SELECT RAISE(IGNORE); END`);
  };
  const allowUpdate = () => sql('DROP TRIGGER skip_update');
  try {
    await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    const [trigger] = await store.listTaskTriggersForExecution();
    await store.planDagRunDeadlines(dag.dagId, 'run', now, [{
      name: 'alert', state: 'pending', deadlineAt: now, intervalMs: 0,
      reference: { kind: 'dagrun_queued_at' }, callbackKind: 'sync', queue: 'default',
    }]);
    const workloadId = randomUUID();
    await store.enqueueTaskWorkload({ workloadId, dagId: dag.dagId, runId: 'run', taskId: 'work',
      mapIndex: -1, tryNumber: 1, bundleName: 'bundle', bundleVersion: 'a'.repeat(64), payload: 'work' });
    await store.enqueueConnectionTestRequest({ connectionId: 'sample', connType: 'example' }, 'a'.repeat(64));
    const claims = [
      ['task_workloads', () => store.claimNextTaskWorkload('worker', 'default', now, expires),
        async () => (await store.getTaskWorkload(workloadId)).state],
      ['connection_test_requests', () => store.claimNextConnectionTestRequest('worker', 'default', now, expires),
        async () => (await store.getConnectionTestRequest('a'.repeat(64))).state],
      ['task_triggers', () => store.claimTaskTriggerForExecution(trigger.triggerId, 'worker', now, expires),
        async () => (await store.db.selectFrom('task_triggers').select('state')
          .where('trigger_id', '=', trigger.triggerId).executeTakeFirstOrThrow()).state],
      ['dag_run_deadlines', () => store.claimDagRunDeadline(dag.dagId, 'run', 'alert', 'worker', now, expires),
        async () => (await store.db.selectFrom('dag_run_deadlines').select('state')
          .where('dag_id', '=', dag.dagId).executeTakeFirstOrThrow()).state],
    ];
    for (const [table, claim, state] of claims) {
      const before = await state();
      await rejectUpdate(table);
      assert.equal(await claim(), null, table);
      assert.equal(await state(), before, table);
      await allowUpdate();
      assert.ok(await claim(), table);
      assert.equal(await state(), 'running', table);
    }
    await rejectUpdate('task_triggers', "NEW.state = 'waiting'");
    await store.releaseTaskTriggerExecution(trigger.triggerId, 'worker');
    assert.equal(await claims[2][2](), 'running');
    await allowUpdate();
    await store.releaseTaskTriggerExecution(trigger.triggerId, 'worker');
    assert.equal(await claims[2][2](), 'waiting');
  } finally { await store.close(); }
});

test('HITL responses and timeouts roll back if their conditional writes are rejected', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const sql = (statement) => store.db.executeQuery(CompiledQuery.raw(statement));
  const dag = new DAG({ dagId: 'review_conflicts', tasks: [
    task('review', ({ requestInput }) => requestInput({ subject: 'Review', options: ['yes', 'no'] })),
  ] });
  const input = { dagId: dag.dagId, runId: 'run', taskId: 'review', mapIndex: -1,
    chosenOptions: ['yes'], paramsInput: {}, respondedByUser: { id: 'reviewer', name: 'Reviewer' } };
  const detail = () => store.getHITLDetail(dag.dagId, 'run', 'review');
  const rejectUpdate = (table, condition) => sql(`CREATE TEMP TRIGGER skip_update BEFORE UPDATE ON ${table}
    WHEN ${condition} BEGIN SELECT RAISE(IGNORE); END`);
  try {
    await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    const [trigger] = await store.listTaskTriggersForExecution();
    for (const [table, condition] of [
      ['hitl_details', 'NEW.responded_at IS NOT NULL'],
      ['task_triggers', "NEW.state = 'fired'"],
    ]) {
      await rejectUpdate(table, condition);
      await assert.rejects(store.submitHITLResponse(input), { name: 'HITLDetailConflictError' });
      assert.equal((await detail()).respondedAt, null);
      await sql('DROP TRIGGER skip_update');
    }
    const now = new Date();
    assert.ok(await store.claimTaskTriggerForExecution(trigger.triggerId, 'worker', now, new Date(+now + 60_000)));
    await rejectUpdate('hitl_details', 'NEW.timed_out = 1');
    const timeout = { kind: 'hitl_timeout', requestIndex: (await detail()).requestIndex };
    assert.equal(await store.fireTaskTrigger(trigger.triggerId, 'worker', timeout), false);
    assert.equal((await detail()).timedOut, false);
    await sql('DROP TRIGGER skip_update');
    assert.equal(await store.fireTaskTrigger(trigger.triggerId, 'worker', timeout), true);
    assert.equal((await detail()).timedOut, true);
  } finally { await store.close(); }
});
