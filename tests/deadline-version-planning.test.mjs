import assert from 'node:assert/strict';
import test from 'node:test';
import { createSqliteMetadataStore, DAG, task } from '../dist/index.js';
import { createManualDagRun } from '../dist/manual-dag-run-service.js';

function planningTarget(record) {
  const run = record.dagRun;
  return { dagId: run.dagId, runId: run.runId, dagVersionId: run.executionDagVersionId ?? run.createdDagVersionId,
    recordId: record.id, queuedAt: run.queuedAt, startDate: run.startDate, state: run.state };
}

test('empty deadline plans ignore outdated unversioned definitions', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const dagId = 'deadline_version_planning';
  const definition = (description) => new DAG({ dagId, description, disableBundleVersioning: true,
    isPausedUponCreation: false, tasks: [task('work', () => 1)] }).toDefinition();
  const create = async (runId) => planningTarget((await createManualDagRun(store, {
    dagId, runId, logicalDate: null, triggeredBy: 'cli',
  })).record);
  try {
    await store.saveDagDefinition(definition('first'));
    const old = await create('old');
    await store.saveDagDefinition(definition('current'));
    const current = [await create('current_a'), await create('current_b')];
    assert.notEqual(old.dagVersionId, current[0].dagVersionId);
    await store.planEmptyDagRunDeadlines([old, ...current], new Date());
    const rows = await store.db.selectFrom('dag_runs').select(['run_id', 'deadline_planned'])
      .where('dag_id', '=', dagId).orderBy('run_id').execute();
    assert.deepEqual(rows, [
      { run_id: 'current_a', deadline_planned: 1 },
      { run_id: 'current_b', deadline_planned: 1 },
      { run_id: 'old', deadline_planned: 0 },
    ]);
    await store.refreshUnversionedDagRunVersions();
    const refreshed = planningTarget(await store.getDagRunRecord(dagId, 'old'));
    await store.planEmptyDagRunDeadlines([old], new Date());
    assert.equal((await store.db.selectFrom('dag_runs').select('deadline_planned')
      .where('dag_id', '=', dagId).where('run_id', '=', 'old').executeTakeFirstOrThrow()).deadline_planned, 0);
    await store.planEmptyDagRunDeadlines([refreshed], new Date());
    assert.equal((await store.db.selectFrom('dag_runs').select('deadline_planned')
      .where('dag_id', '=', dagId).where('run_id', '=', 'old').executeTakeFirstOrThrow()).deadline_planned, 1);
  } finally { await store.close(); }
});

test('deadline resolution and claims reject stale run snapshots', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const dagId = 'deadline_snapshot';
  const now = new Date();
  const due = new Date(now.getTime() - 1000);
  const leaseEnd = new Date(now.getTime() + 60_000);
  try {
    await store.saveDagDefinition(new DAG({ dagId, isPausedUponCreation: false,
      tasks: [task('work', () => 1)] }).toDefinition());
    const { record } = await createManualDagRun(store, {
      dagId, runId: 'run', logicalDate: null, triggeredBy: 'cli',
    });
    const target = planningTarget(record);
    const plan = (name, state, deadlineAt) => ({ name, state, deadlineAt,
      reference: { kind: 'dagrun_queued_at' }, intervalMs: 0, callbackKind: 'sync', queue: 'default' });
    await store.planDagRunDeadlines(target, now, [plan('waiting', 'waiting', null), plan('due', 'pending', due)]);

    assert.equal(await store.resolveWaitingDagRunDeadline(dagId, 'run', 'waiting', due, now,
      { ...target, recordId: target.recordId + 1 }), false);
    assert.equal(await store.resolveWaitingDagRunDeadline(dagId, 'run', 'waiting', due, now, target), true);
    assert.equal(await store.claimDagRunDeadline(dagId, 'run', 'due', 'owner', now, leaseEnd,
      now, 'owner', 'outdated-version'), null);
    assert.ok(await store.claimDagRunDeadline(dagId, 'run', 'due', 'owner', now, leaseEnd,
      now, 'owner', target.dagVersionId));
  } finally { await store.close(); }
});
