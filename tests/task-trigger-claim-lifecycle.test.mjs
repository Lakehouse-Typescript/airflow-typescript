import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import { createPostgresMetadataStore, createSqliteMetadataStore, DAG, LocalExecutor, task } from '../dist/index.js';

for (const dialect of ['sqlite', 'postgres']) {
  test(`${dialect} renews, releases and acknowledges ready trigger claims`, {
    skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL,
  }, async () => {
    const store = dialect === 'sqlite' ? createSqliteMetadataStore(':memory:')
      : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
    const dagId = 'trigger_claims_' + randomUUID();
    const owner = randomUUID();
    const until = () => new Date(Date.now() + 60_000);
    const wait = (id) => task(id, (context) => context.defer({ type: 'example.wait', args: {} }));
    try {
      await new LocalExecutor({ metadataStore: store }).run(new DAG({ dagId,
        tasks: [wait('ready'), wait('failed')] }), { runId: 'run' });
      const triggers = (await store.listTaskTriggersForExecution()).filter((item) => item.dagId === dagId);
      const ready = triggers.find((item) => item.taskId === 'ready').triggerId;
      const failed = triggers.find((item) => item.taskId === 'failed').triggerId;
      for (const id of [ready, failed]) assert.ok(await store.claimTaskTriggerForExecution(id, owner, new Date(), until()));
      assert.equal(await store.renewTaskTriggerLease('missing', owner, until()), false);
      const run = await store.getDagRun(dagId, 'run');
      await store.db.updateTable('dag_runs').set({ state: 'queued' })
        .where('dag_id', '=', dagId).where('run_id', '=', 'run').execute();
      assert.equal(await store.renewTaskTriggerLease(ready, owner, until()), false);
      await store.db.updateTable('dag_runs').set({ state: run.state })
        .where('dag_id', '=', dagId).where('run_id', '=', 'run').execute();
      assert.equal(await store.fireTaskTrigger(ready, owner, { value: 1 }), true);
      assert.equal(await store.failTaskTrigger(failed, owner, { name: 'Error', message: 'failed', stack: null }), true);
      const claimed = await store.claimReadyTaskTriggers(dagId, 'run', owner, new Date(), until());
      assert.deepEqual(claimed.map((item) => item.triggerId).sort(), [ready, failed].sort());
      assert.equal(await store.renewTaskTriggerClaims([ready, failed], owner, until()), true);
      assert.equal(await store.renewTaskTriggerClaims([ready, 'missing'], 'other', until()), false);
      await assert.rejects(store.renewTaskTriggerClaims([ready], owner, new Date(NaN)), TypeError);
      await store.releaseTaskTriggerClaims([ready, failed], 'other');
      await store.releaseTaskTriggerClaims([ready, failed, 'missing'], owner);
      const reclaimed = await store.claimReadyTaskTriggers(dagId, 'run', owner, new Date(), until());
      assert.deepEqual(reclaimed.map((item) => item.triggerId).sort(), [ready, failed].sort());
      await store.acknowledgeTaskTriggerClaims([ready, failed], owner);
      assert.equal(await store.renewTaskTriggerClaims([ready, failed], owner, until()), true);
      assert.deepEqual(await store.claimReadyTaskTriggers(dagId, 'run', owner, new Date(), until()), []);
    } finally {
      try { await store.deleteDagDefinition(dagId); } finally { await store.close(); }
    }
  });
}
