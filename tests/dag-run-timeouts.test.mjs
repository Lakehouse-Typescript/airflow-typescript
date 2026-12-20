import assert from 'node:assert/strict';
import { setTimeout as delay } from 'node:timers/promises';
import test from 'node:test';
import { createSqliteMetadataStore, DAG, LocalExecutor, task } from '../dist/index.js';

test('a DAG timeout interrupts active work and skips downstream tasks', { timeout: 15_000 }, async () => {
  const active = task('active', async ({ signal }) => {
    await delay(5000, undefined, { signal });
    return 'finished';
  });
  let downstreamRan = false;
  const downstream = task('downstream', () => { downstreamRan = true; }).dependsOn(active);
  const dag = new DAG({ dagId: 'timeout', dagRunTimeoutMs: 100, tasks: [active, downstream] });
  const result = await new LocalExecutor().run(dag, { runId: 'run' });
  assert.equal(result.dagRun.state, 'failed');
  assert.equal(downstreamRan, false);
  assert.equal(result.taskInstances.find((item) => item.taskId === 'active').state, 'skipped');
  const disabled = new DAG({ dagId: 'disabled', dagRunTimeoutMs: 0, tasks: [task('work', () => 1)] });
  assert.equal((await new LocalExecutor().run(disabled)).dagRun.state, 'success');
  assert.throws(() => new DAG({ dagId: 'invalid', dagRunTimeoutMs: -1, tasks: [] }), RangeError);
});

test('resuming an expired DAG records the timeout and skips unfinished tasks', { timeout: 15_000 }, async () => {
  const store = createSqliteMetadataStore(':memory:');
  const dag = new DAG({ dagId: 'expired', dagRunTimeoutMs: 1000,
    tasks: [task('work', () => 1), task('cleanup', () => 1).asTeardown()] });
  const executor = new LocalExecutor({ metadataStore: store });
  try {
    await executor.run(dag, { runId: 'run' });
    const past = new Date(Date.now() - 60_000).toISOString();
    await store.db.updateTable('dag_runs').set({ state: 'running', start_date: past, end_date: null })
      .where('dag_id', '=', dag.dagId).where('run_id', '=', 'run').execute();
    await store.db.updateTable('task_instances').set({ state: 'none', start_date: null, end_date: null })
      .where('dag_id', '=', dag.dagId).where('run_id', '=', 'run').execute();
    const record = await store.getDagRunRecord(dag.dagId, 'run');
    const result = await executor.resumePersisted(dag, record, []);
    assert.equal(result.dagRun.state, 'failed');
    assert.ok((await store.listTaskInstances(dag.dagId, 'run')).every((item) => item.state === 'skipped'));
  } finally { await store.close(); }
});
