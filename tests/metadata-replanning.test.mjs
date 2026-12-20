import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import { createPostgresMetadataStore, createSqliteMetadataStore, DAG, LocalExecutor, task } from '../dist/index.js';


const makeStore = (dialect) => dialect === 'sqlite' ? createSqliteMetadataStore(':memory:')
  : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);

async function closeStore(store, dialect, dagIds) {
  try {
    if (dialect === 'postgres') for (const dagId of dagIds) await store.deleteDagDefinition(dagId);
  } finally { await store.close(); }
}

for (const dialect of ['sqlite', 'postgres']) {
  const options = { skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL, timeout: 60_000 };
  test(`${dialect} unversioned refresh leaves the run unchanged when executor resolution fails`, options, async () => {
    const store = makeStore(dialect);
    const dagId = 'refresh_executor_error_' + randomUUID();
    const original = new DAG({ dagId, disableBundleVersioning: true, tasks: [task('work', () => 1)] });
    const updated = new DAG({ dagId, disableBundleVersioning: true,
      tasks: [task('work', () => 2, { executor: 'OtherExecutor', queue: 'updated' })] });
    const failure = new Error('Executor is unavailable');
    const resolveExecutor = (_team, requested) => {
      if (requested === 'OtherExecutor') throw failure;
      return requested ?? 'LocalExecutor';
    };
    try {
      const result = await new LocalExecutor({ metadataStore: store }).run(original, { runId: 'run' });
      await store.clearTaskInstances(result.taskInstances.map((item) => ({
        dagId, runId: 'run', taskId: item.taskId, mapIndex: item.mapIndex, maxTries: 1,
      })));
      const beforeRun = await store.getDagRun(dagId, 'run');
      const beforeTask = await store.getTaskInstance(dagId, 'run', 'work');
      await store.saveDagDefinition(updated.toDefinition());
      await assert.rejects(store.refreshUnversionedDagRunVersions(undefined, 'LocalExecutor', new Date(), resolveExecutor),
        (error) => error === failure);
      const reported = [];
      await store.refreshUnversionedDagRunVersions(undefined, 'LocalExecutor', new Date(), resolveExecutor,
        (error, id) => {
          assert.equal(reported.length, 0, 'a run should be reported once per refresh');
          reported.push([error, id]);
        });
      assert.deepEqual(reported, [[failure, dagId]]);
      assert.equal((await store.getDagRun(dagId, 'run')).executionDagVersionId, beforeRun.executionDagVersionId);
      assert.deepEqual(await store.getTaskInstance(dagId, 'run', 'work'), beforeTask);
      await store.refreshUnversionedDagRunVersions(undefined, 'LocalExecutor', new Date(), (_team, requested) => requested ?? 'LocalExecutor');
      const refreshed = await store.getTaskInstance(dagId, 'run', 'work');
      assert.equal(refreshed.executor, 'OtherExecutor');
      assert.equal(refreshed.queue, 'updated');
      assert.notEqual(refreshed.dagVersionId, beforeTask.dagVersionId);
    } finally { await closeStore(store, dialect, [dagId]); }
  });

  test(`${dialect} deadline replanning updates changed work and keeps delivered deadlines`, options, async () => {
    const store = makeStore(dialect);
    const dagId = 'replan_deadlines_' + randomUUID();
    const now = new Date();
    const due = new Date(now.getTime() - 10_000);
    const later = new Date(now.getTime() + 30_000);
    const deadline = (name, overrides = {}) => ({ name, state: 'pending', deadlineAt: due,
      reference: { kind: 'dagrun_queued_at' }, intervalMs: 0, callbackKind: 'sync', queue: 'default', ...overrides });
    try {
      await new LocalExecutor({ metadataStore: store }).run(new DAG({ dagId, isPausedUponCreation: false,
        tasks: [task('work', () => 1)] }), { runId: 'run' });
      await store.db.updateTable('dag_runs').set({ state: 'running', end_date: null }).where('dag_id', '=', dagId).execute();
      await store.planDagRunDeadlines(dagId, 'run', now, [deadline('changed'), deadline('delivered'), deadline('removed')]);
      const expiry = new Date(now.getTime() + 60_000);
      assert.ok(await store.claimDagRunDeadline(dagId, 'run', 'changed', 'owner', now, expiry));
      assert.equal(await store.retryDagRunDeadline(dagId, 'run', 'changed', 'owner', later,
        { name: 'Error', message: 'temporary', stack: null }), true);
      assert.ok(await store.claimDagRunDeadline(dagId, 'run', 'delivered', 'owner', now, expiry));
      assert.equal(await store.finishDagRunDeadline(dagId, 'run', 'delivered', 'owner', now), true);
      await store.planDagRunDeadlines(dagId, 'run', now, [
        deadline('changed', { deadlineAt: later, intervalMs: 30_000, queue: 'updated' }),
        deadline('delivered', { deadlineAt: later }),
      ]);
      const rows = await store.db.selectFrom('dag_run_deadlines').selectAll().where('dag_id', '=', dagId).execute();
      const changed = rows.find((row) => row.deadline_name === 'changed');
      assert.equal(changed.state, 'pending');
      assert.equal(changed.next_attempt_at, later.toISOString());
      assert.equal(changed.deadline_at, later.toISOString());
      assert.equal(changed.queue, 'updated');
      assert.equal(changed.last_error_json, null);
      assert.equal(rows.find((row) => row.deadline_name === 'delivered').state, 'delivered');
      assert.equal(rows.find((row) => row.deadline_name === 'removed').state, 'skipped');
      await store.planDagRunDeadlines(dagId, 'run', now, []);
      const remaining = await store.db.selectFrom('dag_run_deadlines').selectAll().where('dag_id', '=', dagId).execute();
      assert.equal(remaining.find((row) => row.deadline_name === 'changed').state, 'skipped');
      assert.equal(remaining.find((row) => row.deadline_name === 'delivered').state, 'delivered');
    } finally { await closeStore(store, dialect, [dagId]); }
  });

  test(`${dialect} unversioned refresh respects the requested DAG scope`, options, async () => {
    const store = makeStore(dialect);
    const ids = ['refresh_in_scope_', 'refresh_outside_scope_'].map((prefix) => prefix + randomUUID());
    const makeDag = (dagId, queue) => new DAG({ dagId, disableBundleVersioning: true,
      tasks: [task('work', () => 1, { queue })] });
    try {
      for (const dagId of ids) {
        const result = await new LocalExecutor({ metadataStore: store }).run(makeDag(dagId, 'original'), { runId: 'run' });
        await store.clearTaskInstances(result.taskInstances.map((item) => ({
          dagId, runId: 'run', taskId: item.taskId, mapIndex: item.mapIndex, maxTries: 1,
        })));
        await store.saveDagDefinition(makeDag(dagId, 'updated').toDefinition());
      }
      await store.refreshUnversionedDagRunVersions({ dagIds: [ids[0]] });
      assert.equal((await store.getTaskInstance(ids[0], 'run', 'work')).queue, 'updated');
      assert.equal((await store.getTaskInstance(ids[1], 'run', 'work')).queue, 'original');
      await store.refreshUnversionedDagRunVersions({ dagIds: [ids[1]] });
      assert.equal((await store.getTaskInstance(ids[1], 'run', 'work')).queue, 'updated');
    } finally { await closeStore(store, dialect, ids); }
  });
}
