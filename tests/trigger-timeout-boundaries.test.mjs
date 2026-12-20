import assert from 'node:assert/strict';
import test from 'node:test';
import { createSqliteMetadataStore, DAG, LocalExecutor, task, TriggererService, TriggerRegistry }
  from '../dist/index.js';

for (const expiredBeforeStart of [true, false]) {
  test(`a trigger expires ${expiredBeforeStart ? 'before starting' : 'as its result arrives'}`, {
    timeout: 15_000,
  }, async () => {
    const store = createSqliteMetadataStore(':memory:');
    const realNow = Date.now;
    let clock = realNow();
    const deadline = clock + 10_000;
    let calls = 0, report;
    const failure = new Promise((resolve) => { report = resolve; });
    const registry = new TriggerRegistry().register('deadline', () => ({
      run() {
        calls++;
        clock = deadline + 1;
        return Promise.resolve({ ready: true });
      },
    }));
    const triggerer = new TriggererService({ metadataStore: store, triggerRegistry: registry, onError: report });
    const dag = new DAG({ dagId: 'trigger_deadline', tasks: [task('wait', ({ defer }) =>
      defer({ type: 'deadline', args: {} }, { timeoutMs: 60_000 }))] });
    try {
      await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
      await store.db.updateTable('task_triggers').set({ timeout_at: new Date(expiredBeforeStart ? 0 : deadline).toISOString() })
        .where('dag_id', '=', dag.dagId).execute();
      Date.now = () => clock;
      await triggerer.runOnce();
      const error = await failure;
      assert.equal(error.name, 'TriggerTimeoutError');
      assert.equal(calls, Number(!expiredBeforeStart));
      const row = await store.db.selectFrom('task_triggers').select('state')
        .where('dag_id', '=', dag.dagId).executeTakeFirstOrThrow();
      assert.equal(row.state, 'failed');
    } finally {
      Date.now = realNow;
      await triggerer.stop();
      await store.close();
    }
  });
}
