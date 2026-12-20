import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import { sql } from 'kysely';
import { createPostgresMetadataStore, createSqliteMetadataStore, DAG, task } from '../dist/index.js';

const date = (day) => new Date(`2026-01-${String(day).padStart(2, '0')}T00:00:00Z`);

for (const dialect of ['sqlite', 'postgres']) {
  test(`${dialect} auto-pause uses the latest runs in run-after and insertion order`, {
    skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL,
  }, async () => {
    const store = dialect === 'sqlite' ? createSqliteMetadataStore(':memory:')
      : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
    const ids = [];
    const makeDag = async (limit = 2) => {
      const dagId = 'auto_pause_' + randomUUID();
      ids.push(dagId);
      const dag = new DAG({ dagId, maxConsecutiveFailedDagRuns: limit, isPausedUponCreation: false,
        tasks: [task('work', () => 1)] });
      await store.saveDagDefinition(dag.toDefinition());
      return dagId;
    };
    const add = async (dagId, runId, state, after, logical = after, runType = 'scheduled') => {
      const run = { dagId, runId, runType, state, queuedAt: date(1), logicalDate: date(logical),
        partitionKey: null, partitionDate: null, dataIntervalStart: null, dataIntervalEnd: null,
        runAfter: date(after), startDate: null, endDate: null };
      await store.createDagRun(run, { type: 'dag_run_state', dagId, runId, state, timestamp: date(1) }, {});
      return run;
    };
    const scheduling = async (dagId) => (await store.getDagDefinitionRecord(dagId)).schedulingState;
    const fail = async (dagId, runId) => assert.equal(
      await store.setDagRunState(dagId, runId, 'failed', [], date(20)), 'updated');
    try {
      for (const intermediate of ['queued', 'running', 'success']) {
        const dagId = await makeDag();
        await add(dagId, 'old_failure', 'failed', 1);
        await add(dagId, 'intermediate', intermediate, 2);
        await add(dagId, 'latest', 'running', 3, 1, 'manual');
        await fail(dagId, 'latest');
        assert.equal(await scheduling(dagId), 'active', intermediate);
        await fail(dagId, 'intermediate');
        assert.equal(await scheduling(dagId), 'paused', intermediate);
      }

      const ordered = await makeDag();
      if (dialect === 'sqlite') {
        const plan = await sql`explain query plan select state from dag_runs
          where dag_id = ${ordered} order by run_after desc, id desc limit 2`.execute(store.db);
        assert.match(plan.rows.map((row) => row.detail).join(' '), /dag_runs_dag_run_after_id_idx/);
        assert.doesNotMatch(plan.rows.map((row) => row.detail).join(' '), /TEMP B-TREE/i);
      }
      await add(ordered, 'z_old_success', 'success', 1, 10);
      await add(ordered, 'z_first', 'failed', 2, 2, 'backfill');
      const last = await add(ordered, 'a_last', 'running', 2, 1, 'manual');
      await store.recordDagRunState({ ...last, state: 'failed' },
        { type: 'dag_run_state', dagId: ordered, runId: last.runId, state: 'failed', timestamp: date(20) });
      assert.equal(await scheduling(ordered), 'paused');

      const disabled = await makeDag(0);
      await add(disabled, 'first', 'running', 1);
      await fail(disabled, 'first');
      assert.equal(await scheduling(disabled), 'active');

      const concurrent = await makeDag();
      await add(concurrent, 'first', 'running', 1);
      await add(concurrent, 'second', 'running', 2);
      await Promise.all([fail(concurrent, 'first'), fail(concurrent, 'second')]);
      assert.equal(await scheduling(concurrent), 'paused');
    } finally {
      try { for (const id of ids) await store.deleteDagDefinition(id); } finally { await store.close(); }
    }
  });
}
