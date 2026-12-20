import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import { createPostgresMetadataStore, createSqliteMetadataStore, DAG, LocalExecutor, task } from '../dist/index.js';
import { DagRunLeaseLostError } from '../dist/dag-run-lease.js';
import { TriggerDagPausedError } from '../dist/trigger-dag-run-types.js';

for (const dialect of ['sqlite', 'postgres']) {
  test(`${dialect} trigger resets honor version selection, pause and parent fencing`, {
    skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL,
    timeout: 60_000,
  }, async () => {
    const store = dialect === 'sqlite' ? createSqliteMetadataStore(':memory:')
      : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
    const suffix = randomUUID();
    const parentId = 'middle_' + suffix;
    const targets = ['alpha_', 'zulu_'].map((prefix) => prefix + suffix);
    const ids = [parentId, ...targets];
    const definition = (dagId, latest = false, retries = 1) => new DAG({ dagId, isPausedUponCreation: false,
      description: 'version_' + retries, rerunWithLatestVersion: latest,
      tasks: [task('work', () => 1, { retries })] });
    try {
      for (const id of ids) await new LocalExecutor({ metadataStore: store }).run(definition(id), { runId: 'run' });
      const old = await Promise.all(targets.map((id) => store.getDagRun(id, 'run')));
      for (const [index, id] of targets.entries()) await store.saveDagDefinition(definition(id, index === 1, 3).toDefinition());
      await store.db.updateTable('dag_runs').set({ state: 'running', end_date: null })
        .where('dag_id', '=', parentId).where('run_id', '=', 'run').execute();
      const token = await store.claimDagRunExecutionLease(parentId, 'run', 'running');
      assert.ok(token);
      const parent = { dagId: parentId, runId: 'run', executionLease: token };
      await assert.rejects(store.resetDagRunForTrigger(targets[0], 'run', { ...parent, executionLease: 'expired' }),
        DagRunLeaseLostError);
      await store.setDagSchedulingState(targets[0], 'paused');
      await assert.rejects(store.resetDagRunForTrigger(targets[0], 'run', parent, true), TriggerDagPausedError);
      assert.equal((await store.getDagRun(targets[0], 'run')).state, 'success');
      await store.setDagSchedulingState(targets[0], 'active');
      for (const [index, id] of targets.entries()) {
        assert.equal(await store.resetDagRunForTrigger(id, 'run', parent, true), true);
        const run = await store.getDagRun(id, 'run');
        const work = await store.getTaskInstance(id, 'run', 'work', -1);
        assert.equal(run.state, 'queued');
        assert.equal(work.state, 'none');
        assert.equal(work.maxTries, index === 1 ? 5 : 3);
        assert.equal(run.createdDagVersionId === old[index].createdDagVersionId, index === 0);
      }
    } finally {
      try { for (const id of ids) await store.deleteDagDefinition(id); } finally { await store.close(); }
    }
  });
}
