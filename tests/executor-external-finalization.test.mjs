import assert from 'node:assert/strict';
import test from 'node:test';
import { createSqliteMetadataStore, DAG, LocalExecutor, task } from '../dist/index.js';

for (const finalState of ['success', 'failed']) {
  test(`a run finalized externally as ${finalState} keeps its persisted outcome`, { timeout: 15_000 }, async () => {
    const store = createSqliteMetadataStore(':memory:');
    let start, release;
    const started = new Promise((resolve) => { start = resolve; });
    const gate = new Promise((resolve) => { release = resolve; });
    const work = task('work', async () => { start(); await gate; return 'late'; });
    const dag = new DAG({ dagId: 'external_' + finalState, tasks: [work, task('next', () => 'next').dependsOn(work)] });
    const running = new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    try {
      await started;
      assert.equal(await store.setDagRunState(dag.dagId, 'run', finalState, dag.toDefinition().tasks,
        new Date(), finalState === 'failed' ? { timedOut: true } : {}), 'updated');
      const persisted = await store.getDagRun(dag.dagId, 'run');
      release();
      const result = await running;
      assert.equal(result.dagRun.state, finalState);
      assert.equal(result.dagRun.endDate.getTime(), persisted.endDate.getTime());
      assert.equal((await store.getDagRun(dag.dagId, 'run')).state, finalState);
    } finally { release(); await running.catch(() => {}); await store.close(); }
  });
}
