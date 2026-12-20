import assert from 'node:assert/strict';
import test from 'node:test';
import { createSqliteMetadataStore, DAG, LocalExecutor, task } from '../dist/index.js';
import { keepEventLoopAliveForTest } from './helpers/keep-event-loop-alive.mjs';

for (const persisted of [false, true]) {
  test(`DAG timeout stops active work and records unscheduled tasks (${persisted ? 'stored' : 'local'})`,
    { timeout: 20_000 }, async () => {
      const store = persisted ? createSqliteMetadataStore(':memory:') : null;
      const releaseKeepAlive = keepEventLoopAliveForTest();
      let started = false, stopped = false;
      const running = task('running', async ({ signal }) => {
        started = true;
        await new Promise((resolve) => {
          const stop = () => { stopped = true; resolve(); };
          if (signal.aborted) stop();
          else signal.addEventListener('abort', stop, { once: true });
        });
        return 'late';
      });
      const downstream = task('downstream', () => assert.fail('Timed-out task ran')).dependsOn(running);
      const final = task('final', () => assert.fail('Timed-out task ran')).dependsOn(downstream);
      const dag = new DAG({ dagId: 'active_timeout', dagRunTimeoutMs: 3000, tasks: [running, downstream, final] });
      try {
        const result = await new LocalExecutor(store ? { metadataStore: store } : {}).run(dag, { runId: 'run' });
        assert.equal(started, true);
        assert.equal(stopped, true);
        assert.equal(result.dagRun.state, 'failed');
        const states = Object.fromEntries(result.taskInstances.map((item) => [item.taskId, item.state]));
        assert.equal(states.downstream, 'skipped');
        assert.equal(states.final, 'skipped');
        if (store) assert.equal((await store.getDagRun(dag.dagId, 'run')).state, 'failed');
      } finally {
        releaseKeepAlive();
        await store?.close();
      }
    });
}
