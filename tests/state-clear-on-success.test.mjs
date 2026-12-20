import assert from 'node:assert/strict';
import test from 'node:test';
import { createSqliteMetadataStore, DAG, LocalExecutor, task } from '../dist/index.js';

test('successful tasks clear their state while failed tasks retain it when configured', async () => {
  const key = 'AIRFLOW__STATE_STORE__CLEAR_ON_SUCCESS';
  const previous = process.env[key];
  process.env[key] = 'true';
  const store = createSqliteMetadataStore(':memory:');
  try {
    const write = async (context) => { await context.client.taskStateStore.set('cursor', 42); };
    const success = task('success', async (context) => { await write(context); return 'done'; });
    const failure = task('failure', async (context) => { await write(context); throw new Error('stop'); });
    const dag = new DAG({ dagId: 'clear_state', tasks: [success, failure] });
    const result = await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    assert.equal(result.dagRun.state, 'failed');
    assert.equal(result.taskInstances.find((item) => item.taskId === 'success').state, 'success');
    assert.equal(result.taskInstances.find((item) => item.taskId === 'failure').state, 'failed');
    assert.equal(await store.getTaskStateStoreEntry(dag.dagId, 'run', 'success', -1, 'cursor'), null);
    assert.equal((await store.getTaskStateStoreEntry(dag.dagId, 'run', 'failure', -1, 'cursor')).value, 42);
  } finally {
    if (previous === undefined) delete process.env[key]; else process.env[key] = previous;
    await store.close();
  }
});
