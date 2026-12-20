import assert from 'node:assert/strict';
import test from 'node:test';
import { createSqliteMetadataStore, DAG, LocalExecutor, task } from '../dist/index.js';
import { DagRunDefinitionChangedError } from '../dist/dag-run-lease.js';
import { createManualDagRun } from '../dist/manual-dag-run-service.js';

for (const outcome of ['retry', 'definition changed', 'storage failure', 'already success', 'already failed']) {
  test(`an expired run handles ${outcome} while persisting its timeout`, { timeout: 15_000 }, async () => {
    const store = createSqliteMetadataStore(':memory:');
    let calls = 0;
    const dag = new DAG({ dagId: 'timeout_recovery', dagRunTimeoutMs: 1000,
      tasks: [task('work', () => { calls++; return 'done'; })] });
    const update = store.setDagRunState;
    let timeouts = 0;
    try {
      await store.saveDagDefinition(dag.toDefinition());
      await createManualDagRun(store, { dagId: dag.dagId, runId: 'run', logicalDate: null, triggeredBy: 'cli' });
      await store.db.updateTable('dag_runs').set({ state: 'running',
        start_date: new Date(Date.now() - 60_000).toISOString(), end_date: null })
        .where('dag_id', '=', dag.dagId).where('run_id', '=', 'run').execute();
      store.setDagRunState = async function (...args) {
        if (!args[5]?.timedOut) return await update.apply(this, args);
        timeouts++;
        if (outcome === 'retry' && timeouts === 1) return 'conflict';
        if (outcome === 'definition changed') throw new DagRunDefinitionChangedError();
        if (outcome === 'storage failure') throw new Error('Timeout storage unavailable');
        if (outcome.startsWith('already')) {
          await this.db.updateTable('dag_runs').set({ state: outcome.slice(8), end_date: new Date().toISOString() })
            .where('dag_id', '=', dag.dagId).where('run_id', '=', 'run').execute();
          return 'conflict';
        }
        return await update.apply(this, args);
      };
      const record = await store.getDagRunRecord(dag.dagId, 'run');
      const result = new LocalExecutor({ metadataStore: store }).resumePersisted(dag, record, []);
      if (outcome === 'storage failure') {
        await assert.rejects(result, /Timeout storage unavailable/);
        assert.equal((await store.getDagRun(dag.dagId, 'run')).state, 'running');
      } else {
        const expected = outcome === 'retry' ? 'failed' : outcome === 'definition changed' ? 'queued' : outcome.slice(8);
        assert.equal((await result).dagRun.state, expected);
        assert.equal((await store.getDagRun(dag.dagId, 'run')).state, expected);
      }
      assert.equal(timeouts, outcome === 'retry' ? 2 : 1);
      assert.equal(calls, 0);
    } finally {
      store.setDagRunState = update;
      await store.close();
    }
  });
}
