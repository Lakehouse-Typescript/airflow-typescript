import assert from 'node:assert/strict';
import test from 'node:test';
import { createSqliteMetadataStore, DAG, LocalExecutor, task } from '../dist/index.js';

for (const finalState of ['success', 'failed']) {
  test(`an external ${finalState} result wins during executor finalization`, async () => {
    const store = createSqliteMetadataStore(':memory:');
    const dag = new DAG({ dagId: 'finalization_race', tasks: [task('work', () => {
      if (finalState === 'success') throw new Error('Local failure');
      return 'done';
    })] });
    const getRun = store.getDagRun;
    const listInstances = store.listTaskInstances;
    const recordTask = store.recordTaskInstanceState;
    let terminal = false;
    let snapshotReads = 0;
    let finalized = false;
    store.recordTaskInstanceState = async function (...args) {
      const result = await recordTask.apply(this, args);
      if (['success', 'failed'].includes(args[1]?.state)) terminal = true;
      return result;
    };
    store.listTaskInstances = function (...args) {
      snapshotReads++;
      return listInstances.apply(this, args);
    };
    store.getDagRun = async function (...args) {
      const previousReads = snapshotReads;
      await Promise.resolve();
      const pairedWithTaskSnapshot = snapshotReads !== previousReads;
      const run = await getRun.apply(this, args);
      if (terminal && !pairedWithTaskSnapshot && !finalized && run?.state === 'running') {
        finalized = true;
        assert.equal(await store.setDagRunState(dag.dagId, 'run', finalState, dag.toDefinition().tasks), 'updated');
      }
      return run;
    };
    try {
      const result = await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
      assert.equal(finalized, true);
      assert.equal(result.dagRun.state, finalState);
      assert.equal((await getRun.call(store, dag.dagId, 'run')).state, finalState);
      assert.deepEqual(result.taskInstances, await listInstances.call(store, dag.dagId, 'run'));
      assert.deepEqual(result.events.filter((event) => event.type === 'dag_run_state').map((event) => event.state),
        ['queued', 'running']);
    } finally {
      await store.close();
    }
  });
}
