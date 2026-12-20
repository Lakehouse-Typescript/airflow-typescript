import assert from 'node:assert/strict';
import test from 'node:test';
import { createSqliteMetadataStore, DAG, LocalExecutor, task } from '../dist/index.js';

test('deadline plans preserve retries and paginate pending and expired claims', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const dagId = 'deadline_pages';
  const now = new Date();
  const due = new Date(now.getTime() - 10_000);
  const leaseEnd = new Date(now.getTime() + 60_000);
  const plan = (name, state = 'pending', deadlineAt = due) => ({
    name, state, deadlineAt, reference: { kind: 'dagrun_queued_at' }, intervalMs: 0,
    callbackKind: 'sync', queue: 'default',
  });
  const identity = (row) => [row.runId, row.name];
  try {
    const dag = new DAG({ dagId, isPausedUponCreation: false, tasks: [task('work', () => 1)] });
    for (const runId of ['first', 'second']) {
      await new LocalExecutor({ metadataStore: store }).run(dag, { runId });
    }
    await store.db.updateTable('dag_runs').set({ state: 'running', end_date: null }).where('dag_id', '=', dagId).execute();
    const first = [plan('alpha'), plan('beta'), plan('waiting_a', 'waiting', null), plan('waiting_b', 'waiting', null)];
    await store.planDagRunDeadlines(dagId, 'first', now, first);
    await store.planDagRunDeadlines(dagId, 'second', now, [plan('alpha'), plan('later', 'pending', now), plan('waiting_a', 'waiting', null)]);

    assert.ok(await store.claimDagRunDeadline(dagId, 'first', 'alpha', 'owner', now, leaseEnd));
    const dueRows = await store.listDueDagRunDeadlines('sync', now, 2, leaseEnd);
    assert.deepEqual(dueRows.map(identity), [['first', 'alpha'], ['first', 'beta']]);
    assert.equal(dueRows[0].state, 'running');
    const last = dueRows.at(-1);
    const next = await store.listDueDagRunDeadlines('sync', now, 10, leaseEnd, undefined, {
      after: { dagId, runId: last.runId, name: last.name, nextAttemptAt: last.nextAttemptAt },
    });
    assert.deepEqual(next.map(identity), [['second', 'alpha'], ['second', 'later']]);
    assert.equal((await store.listDueDagRunDeadlines('sync', now, 10, now)).some((row) => row.runId === 'first' && row.name === 'alpha'), false);

    const waiting = await store.listWaitingDagRunDeadlines(undefined, 2, undefined, { startedOnly: true });
    assert.deepEqual(waiting.items.map(identity), [['first', 'waiting_a'], ['first', 'waiting_b']]);
    const remaining = await store.listWaitingDagRunDeadlines(waiting.nextCursor, 10, undefined, { startedOnly: true });
    assert.deepEqual(remaining.items.map(identity), [['second', 'waiting_a']]);
    assert.equal(await store.resolveWaitingDagRunDeadline(dagId, 'first', 'waiting_a', due, now), true);

    const retryAt = new Date(now.getTime() + 30_000);
    assert.equal(await store.retryDagRunDeadline(dagId, 'first', 'alpha', 'owner', retryAt,
      { name: 'Error', message: 'temporary', stack: null }), true);
    assert.ok(await store.claimDagRunDeadline(dagId, 'first', 'beta', 'owner', now, leaseEnd));
    assert.equal(await store.finishDagRunDeadline(dagId, 'first', 'beta', 'owner', now), true);
    await store.planDagRunDeadlines(dagId, 'first', now, [plan('alpha'), plan('beta', 'pending', now)]);
    const rows = await store.db.selectFrom('dag_run_deadlines').selectAll().where('dag_id', '=', dagId)
      .where('run_id', '=', 'first').execute();
    assert.equal(rows.find((row) => row.deadline_name === 'alpha').next_attempt_at, retryAt.toISOString());
    assert.equal(rows.find((row) => row.deadline_name === 'beta').state, 'delivered');
    assert.equal(rows.find((row) => row.deadline_name === 'waiting_b').state, 'skipped');
    await assert.rejects(store.listDueDagRunDeadlines('sync', now, 1, now, undefined, {
      after: { dagId, runId: 'first', name: 'alpha', nextAttemptAt: new Date(NaN) },
    }), /cursor time/);
    await assert.rejects(store.listWaitingDagRunDeadlines(undefined, 1, undefined, { throughRunId: -1 }), /upper bound/);
  } finally { await store.close(); }
});
