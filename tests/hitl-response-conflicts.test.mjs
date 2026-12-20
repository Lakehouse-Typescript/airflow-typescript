import assert from 'node:assert/strict';
import test from 'node:test';
import { createSqliteMetadataStore, DAG, LocalExecutor, task } from '../dist/index.js';

test('human responses validate ownership and roll back when the trigger changed', { timeout: 30_000 }, async () => {
  const store = createSqliteMetadataStore(':memory:');
  const dag = new DAG({ dagId: 'review', tasks: [task('approve', async ({ requestInput }) =>
    requestInput({ subject: 'Review', options: ['yes', 'no'], params: { note: '' } }))] });
  const input = { dagId: 'review', runId: 'run', taskId: 'approve', mapIndex: -1,
    chosenOptions: ['yes'], paramsInput: { note: 'Ready' }, respondedByUser: { id: 'user', name: 'Reviewer' } };
  try {
    await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    const detail = await store.getHITLDetail('review', 'run', 'approve');
    assert.ok(detail);
    for (const [change, error] of [
      [{ mapIndex: -2 }, /map index/], [{ chosenOptions: [] }, /chosenOptions/],
      [{ chosenOptions: ['yes', 1] }, /chosenOptions/], [{ paramsInput: [] }, /plain JSON object/],
      [{ paramsInput: { note: { __type: 'reserved' } } }, /reserved serialization/],
      [{ respondedAt: new Date(NaN) }, /valid date/], [{ respondedByUser: { id: '', name: 'x' } }, /respondent/],
      [{ taskId: 'missing' }, /No HITL request/], [{ requestCreatedAt: new Date(0) }, /replaced/],
      [{ chosenOptions: ['unknown'] }, /selected from/], [{ chosenOptions: ['yes', 'no'] }, /single-choice/],
      [{ paramsInput: { other: 'x' } }, /does not match/],
    ]) await assert.rejects(store.submitHITLResponse({ ...input, ...change }), error);

    const updateTask = (state) => store.db.updateTable('task_instances').set({ state })
      .where('dag_id', '=', 'review').where('run_id', '=', 'run').execute();
    const updateTrigger = (state) => store.db.updateTable('task_triggers').set({ state })
      .where('dag_id', '=', 'review').where('run_id', '=', 'run').execute();
    await updateTask('success');
    await assert.rejects(store.submitHITLResponse(input), { name: 'HITLDetailConflictError' });
    await updateTask('awaiting_input');
    await updateTrigger('fired');
    await assert.rejects(store.submitHITLResponse(input), { name: 'HITLDetailConflictError' });
    assert.equal((await store.getHITLDetail('review', 'run', 'approve')).respondedAt, null);
    await updateTrigger('waiting');
    const [trigger] = await store.listTaskTriggersForExecution();
    const updateArgs = (args) => store.db.updateTable('task_triggers').set({ args_json: JSON.stringify({ value: args }) })
      .where('trigger_id', '=', trigger.triggerId).execute();
    await updateArgs({ ...trigger.specification.args, requestIndex: detail.requestIndex + 1 });
    await assert.rejects(store.submitHITLResponse(input), /active HITL request changed/);
    assert.equal((await store.getHITLDetail('review', 'run', 'approve')).respondedAt, null);
    await updateArgs(trigger.specification.args);
    const responded = await store.submitHITLResponse({ ...input, requestCreatedAt: detail.createdAt });
    assert.deepEqual(responded.chosenOptions, ['yes']);
    assert.deepEqual(responded.paramsInput, { note: 'Ready' });
    await assert.rejects(store.submitHITLResponse(input), /already has a response/);
  } finally { await store.close(); }
});

test('HITL timeout events validate the request and preserve the winning response', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const dag = new DAG({ dagId: 'timeout_event', tasks: [task('approve', async ({ requestInput }) =>
    requestInput({ subject: 'Review', options: ['yes', 'no'], defaults: ['no'], responseTimeoutMs: 60_000 }))] });
  try {
    await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    const [trigger] = await store.listTaskTriggersForExecution();
    const detail = await store.getHITLDetail(dag.dagId, 'run', 'approve');
    const now = new Date();
    assert.ok(await store.claimTaskTriggerForExecution(trigger.triggerId, 'owner', now, new Date(+now + 60_000)));
    await assert.rejects(store.fireTaskTrigger(trigger.triggerId, 'owner', { kind: 'unknown' }),
      /invalid timeout event/);
    assert.equal(await store.fireTaskTrigger(trigger.triggerId, 'owner', {
      kind: 'hitl_timeout', requestIndex: detail.requestIndex + 1,
    }), false);
    const timeout = { kind: 'hitl_timeout', requestIndex: detail.requestIndex,
      response: { chosenOptions: ['no'], paramsInput: {}, respondedAt: null, respondedByUser: null, timedOut: true } };
    assert.equal(await store.fireTaskTrigger(trigger.triggerId, 'owner', timeout), true);
    const completed = await store.getHITLDetail(dag.dagId, 'run', 'approve');
    assert.equal(completed.timedOut, true);
    assert.deepEqual(completed.chosenOptions, ['no']);
    assert.equal(await store.fireTaskTrigger(trigger.triggerId, 'owner', timeout), false);
  } finally { await store.close(); }
});
