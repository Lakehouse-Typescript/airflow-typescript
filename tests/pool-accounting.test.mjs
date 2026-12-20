import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import {
  AirflowApiServer, createPostgresMetadataStore, createSqliteMetadataStore, DAG, LocalExecutor, task,
} from '../dist/index.js';

for (const dialect of ['sqlite', 'postgres']) {
  test(`${dialect} accounts for queued, deferred and human-input tasks in pools`, {
    skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL, timeout: 30_000,
  }, async () => {
    const store = dialect === 'sqlite' ? createSqliteMetadataStore(':memory:')
      : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
    const dagId = 'pool_accounting_' + randomUUID();
    const pool = 'pool_' + randomUUID();
    const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
    try {
      await store.tryCreatePool({ poolName: pool, slots: 3, description: '', includeDeferred: true });
      const states = ['running', 'queued', 'deferred', 'awaiting_input', 'scheduled'];
      const dag = new DAG({ dagId, tasks: states.map((state) => task(state, () => 1, { pool })) });
      await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
      for (const state of states) {
        await store.db.updateTable('task_instances').set({ state })
          .where('dag_id', '=', dagId).where('task_id', '=', state).execute();
      }
      const candidate = await store.getTaskInstance(dagId, 'run', 'scheduled', -1);
      const limits = { maxActiveTasks: 10, maxActiveTisPerDag: null, maxActiveTisPerDagRun: null };
      const stats = async () => {
        const response = await api.app.inject({
          method: 'GET', url: '/api/v2/pools/' + pool, headers: { authorization: 'Bearer test' },
        });
        assert.equal(response.statusCode, 200, response.body);
        return response.json();
      };
      let result = await stats();
      assert.deepEqual([result.running_slots, result.queued_slots, result.deferred_slots,
        result.scheduled_slots, result.occupied_slots, result.open_slots], [1, 1, 1, 1, 3, 0]);
      assert.equal(await store.tryClaimTaskSlots(candidate, limits), null);
      await store.updatePool(pool, { includeDeferred: false });
      result = await stats();
      assert.deepEqual([result.deferred_slots, result.occupied_slots, result.open_slots], [1, 2, 1]);
      const dependency = async () => {
        const response = await api.app.inject({
          method: 'GET', url: `/api/v2/dags/${dagId}/dagRuns/run/taskInstances/scheduled/dependencies`,
          headers: { authorization: 'Bearer test' },
        });
        assert.equal(response.statusCode, 200, response.body);
        return response.json().dependencies.some((item) => item.name === 'Pool Slots Available');
      };
      assert.equal(await dependency(), false);
      const token = await store.tryClaimTaskSlots(candidate, limits);
      assert.ok(token);
      result = await stats();
      assert.deepEqual([result.queued_slots, result.occupied_slots, result.open_slots], [2, 3, 0]);
      await store.releaseTaskSlotClaim(token);
      await store.updatePool(pool, { slots: 1 });
      result = await stats();
      assert.equal(result.open_slots, -1);
      await store.db.updateTable('task_instances').set({ state: 'none' }).where('dag_id', '=', dagId).execute();
      const pending = await store.tryClaimTaskSlots(await store.getTaskInstance(dagId, 'run', 'scheduled'), limits);
      assert.ok(pending);
      result = await stats();
      assert.deepEqual([result.running_slots, result.queued_slots, result.scheduled_slots, result.open_slots], [0, 1, 0, 0]);
      await store.releaseTaskSlotClaim(pending);
      assert.equal((await stats()).open_slots, 1);
    } finally {
      try { await store.deleteDagDefinition(dagId); await store.deletePool(pool); }
      finally { await api.close(); await store.close(); }
    }
  });
}
