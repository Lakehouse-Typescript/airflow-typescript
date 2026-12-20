import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import { createPostgresMetadataStore, createSqliteMetadataStore, DAG, LocalExecutor, task } from '../dist/index.js';

for (const dialect of ['sqlite', 'postgres']) {
  test(`${dialect} skips a deadline when the run finished before it became due`, {
    skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL,
  }, async () => {
    const store = dialect === 'sqlite' ? createSqliteMetadataStore(':memory:')
      : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
    const dagId = 'deadline_finished_' + randomUUID();
    const dag = new DAG({ dagId, tasks: [task('work', () => 1)] });
    const now = new Date();
    const due = new Date(+now + 60_000);
    const expires = new Date(+due + 60_000);
    try {
      await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
      await store.db.updateTable('dag_runs').set({ state: 'running', end_date: null })
        .where('dag_id', '=', dagId).where('run_id', '=', 'run').execute();
      await store.planDagRunDeadlines(dagId, 'run', now, [{
        name: 'alert', state: 'pending', deadlineAt: due, intervalMs: 0,
        reference: { kind: 'dagrun_queued_at' }, callbackKind: 'async', queue: 'default',
      }]);
      assert.equal(await store.setDagRunState(dagId, 'run', 'success', dag.toDefinition().tasks, now), 'updated');
      await assert.rejects(store.claimDagRunDeadline(dagId, 'run', 'alert', 'owner', new Date(NaN), expires, now),
        /scheduling time/);
      assert.equal(await store.claimDagRunDeadline(dagId, 'run', 'alert', 'owner', due, expires), null);
      const row = await store.db.selectFrom('dag_run_deadlines').selectAll()
        .where('dag_id', '=', dagId).where('run_id', '=', 'run').where('deadline_name', '=', 'alert')
        .executeTakeFirstOrThrow();
      assert.equal(row.state, 'skipped');
      assert.equal(row.next_attempt_at, null);
      assert.equal(row.lease_owner, null);
      assert.equal(row.completed_at, due.toISOString());
    } finally {
      try { await store.deleteDagDefinition(dagId); } finally { await store.close(); }
    }
  });
}
