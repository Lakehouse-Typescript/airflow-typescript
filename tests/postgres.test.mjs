import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import { createPostgresMetadataStore, DAG, LocalExecutor, task } from '../dist/index.js';

test('PostgreSQL persists task results and run identity', {
  skip: !process.env.AIRFLOW_TEST_POSTGRES_URL,
}, async () => {
  const store = createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
  const dagId = `postgres_check_${randomUUID()}`;
  try {
    const source = task('source', () => 21);
    const double = task('double', ({ xcom }) => xcom.pull('source') * 2).dependsOn(source);
    const dag = new DAG({ dagId, tasks: [source, double] });
    const result = await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    assert.equal(result.dagRun.state, 'success');
    assert.equal(result.taskInstances.find((instance) => instance.taskId === 'double')?.result, 42);
    assert.equal((await store.getDagRun(dagId, 'run'))?.state, 'success');
    await store.db.updateTable('task_instances').set({ state: 'awaiting_input' })
      .where('dag_id', '=', dagId).where('task_id', '=', 'double').execute();
    const active = await store.listActiveTaskInstancesForTask(dagId, 'double');
    assert.equal(active.length, 1);
    assert.equal(active[0].state, 'awaiting_input');
    assert.equal((await store.listActiveTaskInstancesForTask(dagId, 'source')).length, 0);
  } finally {
    try {
      await store.deleteDagDefinition(dagId);
    } finally {
      await store.close();
    }
  }
});
