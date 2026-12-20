import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import {
  createPostgresMetadataStore, createSqliteMetadataStore, DAG, LocalExecutor, task,
} from '../dist/index.js';

for (const dialect of ['sqlite', 'postgres']) {
  for (const finalState of ['success', 'failed']) {
    test(`${dialect} preserves external ${finalState} after the last scheduling snapshot`, {
      skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL, timeout: 30_000,
    }, async () => {
      const store = dialect === 'sqlite' ? createSqliteMetadataStore(':memory:')
        : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
      const dagId = 'final_read_' + randomUUID();
      const dag = new DAG({ dagId, tasks: [task('work', () => 'done')] });
      const readRun = store.getDagRun;
      const recordTask = store.recordTaskInstanceState;
      let taskFinished = false;
      let finalized = false;
      let external;
      store.recordTaskInstanceState = async function (...args) {
        const result = await recordTask.apply(this, args);
        if (args[1].state === 'success') taskFinished = true;
        return result;
      };
      store.getDagRun = async function (...args) {
        const snapshot = await readRun.apply(this, args);
        if (taskFinished && !finalized && snapshot?.state === 'running') {
          finalized = true;
          assert.equal(await this.setDagRunState(dagId, 'run', finalState, dag.toDefinition().tasks), 'updated');
          external = await readRun.apply(this, args);
        }
        return snapshot;
      };
      try {
        const result = await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
        assert.equal(finalized, true);
        assert.equal(result.dagRun.state, finalState);
        assert.equal(+result.dagRun.endDate, +external.endDate);
        assert.deepEqual(result.taskInstances, await store.listTaskInstances(dagId, 'run'));
        assert.equal((await readRun.call(store, dagId, 'run')).state, finalState);
      } finally {
        store.getDagRun = readRun;
        store.recordTaskInstanceState = recordTask;
        try { await store.deleteDagDefinition(dagId); } finally { await store.close(); }
      }
    });
  }
}
