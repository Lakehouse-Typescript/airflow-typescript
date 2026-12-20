import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import {
  createPostgresMetadataStore, createSqliteMetadataStore, DAG, LocalExecutor, task, taskGroup,
} from '../dist/index.js';
import { createTaskInstanceClearTarget } from '../dist/task-clear-selection.js';

for (const dialect of ['sqlite', 'postgres']) {
  test(`${dialect} refuses to clear a loop gate while a later iteration is running`, {
    skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL, timeout: 30_000,
  }, async () => {
    const store = dialect === 'sqlite' ? createSqliteMetadataStore(':memory:')
      : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
    const dagId = 'loop_active_' + randomUUID();
    let started, release;
    const ready = new Promise((resolve) => { started = resolve; });
    const waiting = new Promise((resolve) => { release = resolve; });
    const loop = taskGroup('loop', () => task('work', async ({ loop }) => {
      if (loop.index === 2) {
        started();
        await waiting;
      }
      return loop.index;
    })).loop({ maxIterations: 2, until: ({ index }) => index === 2 });
    const dag = new DAG({ dagId, tasks: [loop] });
    const executor = new LocalExecutor({ metadataStore: store });
    let running;
    try {
      running = executor.run(dag, { runId: 'run' });
      await Promise.race([ready, running.then(() => { throw new Error('Run ended before the second iteration.'); })]);
      const instances = await store.listTaskInstances(dagId, 'run');
      const later = instances.find((item) => item.taskId === 'loop.work' && item.regionIndex === 2);
      const gate = instances.find((item) => item.taskId === loop.loopDefinition.gateTaskId && item.regionIndex === 1);
      assert.equal(later?.state, 'running');
      assert.equal(gate?.state, 'success');
      const target = createTaskInstanceClearTarget(gate, dag.toDefinition());
      const result = await store.clearTaskInstances([target], { includeLaterLoopIterations: true });
      assert.equal(result.state, 'conflict');
      assert.equal((await store.getTaskInstance(dagId, 'run', gate.taskId, -1, gate.regionId, 1)).state, 'success');
      assert.equal((await store.getTaskInstance(dagId, 'run', later.taskId, -1, later.regionId, 2)).state, 'running');
      release();
      assert.equal((await running).dagRun.state, 'success');
    } finally {
      release();
      await running?.catch(() => {});
      try { await store.deleteDagDefinition(dagId); } finally { await store.close(); }
    }
  });
}
