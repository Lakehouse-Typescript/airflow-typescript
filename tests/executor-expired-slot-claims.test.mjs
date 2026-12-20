import assert from 'node:assert/strict';
import test from 'node:test';
import { createSqliteMetadataStore, DAG, LocalExecutor, sensor, task } from '../dist/index.js';

for (const kind of ['task', 'sensor']) {
  for (const transition of ['queued', 'running']) {
    test(`${kind} reacquires an expired slot before entering ${transition}`, { timeout: 30_000 }, async () => {
      const store = createSqliteMetadataStore(':memory:');
      const record = store.recordTaskInstanceState;
      let expired = false, calls = 0;
      store.recordTaskInstanceState = async function (...args) {
        const [, event, , token] = args;
        if (!expired && event.state === transition && token !== undefined) {
          expired = true;
          await store.db.updateTable('task_slot_claims').set({ expires_at: new Date(0).toISOString() })
            .where('token', '=', token).execute();
        }
        return await record.apply(this, args);
      };
      try {
        const work = () => { calls++; return true; };
        const dag = new DAG({ dagId: 'expired_slot', tasks: [kind === 'task' ? task('work', work) : sensor('work', work)] });
        const result = await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
        assert.equal(expired, true);
        assert.equal(calls, 1);
        assert.equal(result.dagRun.state, 'success');
        assert.equal(result.taskInstances[0].tryNumber, 1);
        assert.deepEqual(await store.db.selectFrom('task_slot_claims').selectAll().execute(), []);
      } finally {
        store.recordTaskInstanceState = record;
        await store.close();
      }
    });
  }
}
