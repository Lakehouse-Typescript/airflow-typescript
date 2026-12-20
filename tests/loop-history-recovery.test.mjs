import assert from 'node:assert/strict';
import test from 'node:test';
import { createSqliteMetadataStore, DAG, LocalExecutor, task, taskGroup } from '../dist/index.js';
import { inlineTaskRunner, TaskExecutionCancelledError } from '../dist/executor/task-runner.js';

for (const history of ['instances-only', 'trajectory-only']) {
  test('resumes a loop with ' + history + ' history', { timeout: 30_000 }, async () => {
    const store = createSqliteMetadataStore(':memory:');
    let interrupted = false;
    const runner = {
      async run(...args) {
        if (!interrupted) {
          interrupted = true;
          throw new TaskExecutionCancelledError();
        }
        return await inlineTaskRunner.run(...args);
      },
    };
    const calls = [];
    const group = taskGroup('loop', () => task('work', ({ loop }) => {
      calls.push(loop.index);
      return loop.index;
    })).loop({ maxIterations: 2, until: ({ index }) => index === 2 });
    const dag = new DAG({ dagId: 'loop_recovery', tasks: [group] });
    const executor = new LocalExecutor({ metadataStore: store, taskRunner: runner });
    try {
      assert.equal((await executor.run(dag, { runId: 'run' })).dagRun.state, 'queued');
      const [original] = await store.listTaskLoopTrajectories(dag.dagId, 'run');
      assert.ok(original);
      const instances = await store.listTaskInstances(dag.dagId, 'run');
      assert.ok(instances.some((instance) => instance.regionId === original.regionId));
      if (history === 'instances-only') {
        await store.db.deleteFrom('task_loop_trajectories').where('dag_id', '=', dag.dagId)
          .where('run_id', '=', 'run').execute();
      } else {
        await store.db.deleteFrom('task_instances').where('dag_id', '=', dag.dagId)
          .where('run_id', '=', 'run').execute();
      }
      const result = await executor.runPersisted(dag, await store.getDagRunRecord(dag.dagId, 'run'));
      assert.equal(result.dagRun.state, 'success');
      assert.deepEqual(calls, [1, 2]);
      const trajectories = await store.listTaskLoopTrajectories(dag.dagId, 'run');
      assert.equal(trajectories.length, 1);
      assert.equal(trajectories[0].regionId, original.regionId);
      assert.deepEqual((await store.listTaskInstances(dag.dagId, 'run'))
        .filter((instance) => instance.taskId === 'loop.work').map((instance) => instance.regionIndex), [1, 2]);
    } finally { await store.close(); }
  });
}
