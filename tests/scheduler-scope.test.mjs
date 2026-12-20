import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import {
  AirflowApiServer, createPostgresMetadataStore, createSqliteMetadataStore, DAG, SchedulerService, task,
} from '../dist/index.js';

for (const dialect of ['sqlite', 'postgres']) {
  test(`${dialect} schedulers select their own runs before applying capacity limits`, {
    skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL,
  }, async () => {
    const directory = await mkdtemp(join(tmpdir(), 'airflow-scope-'));
    const store = dialect === 'sqlite'
      ? createSqliteMetadataStore(join(directory, 'metadata.db'))
      : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
    const ids = ['a_', 'b_'].map((prefix) => prefix + randomUUID());
    const dags = ids.map((dagId) => new DAG({ dagId, tasks: [task('work', () => dagId)] }));
    const schedulers = dags.map((dag) => new SchedulerService({ dags: [dag], metadataStore: store, maxActiveRuns: 1 }));
    const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
    try {
      await schedulers[0].runOnce();
      await schedulers[1].runOnce();
      for (const dagId of ids) {
        const response = await api.app.inject({
          method: 'POST', url: `/api/v2/dags/${dagId}/dagRuns`,
          headers: { authorization: 'Bearer test' }, payload: { dag_run_id: 'run', logical_date: null, conf: {} },
        });
        assert.equal(response.statusCode, 200, response.body);
      }
      await schedulers[1].runOnce();
      await schedulers[1].stop();
      assert.equal((await store.getDagRun(ids[0], 'run')).state, 'queued');
      assert.equal((await store.getDagRun(ids[1], 'run')).state, 'success');

      await store.db.updateTable('dag_runs').set({ state: 'running', end_date: null })
        .where('dag_id', 'in', ids).execute();
      for (const id of ids) {
        const lease = await store.claimDagRunExecutionLease(id, 'run', 'running');
        await store.expireDagRunExecutionLease(id, 'run', lease);
      }
      const replacement = new SchedulerService({ dags: [dags[1]], metadataStore: store, maxActiveRuns: 1 });
      try {
        await replacement.runOnce();
        await replacement.stop();
        assert.equal((await store.getDagRun(ids[0], 'run')).state, 'running');
        assert.equal((await store.getDagRun(ids[1], 'run')).state, 'success');
      } finally {
        await replacement.stop();
      }
      await store.db.updateTable('dag_runs').set({ state: 'running', end_date: null })
        .where('dag_id', 'in', ids).execute();
      assert.deepEqual((await store.listUnplannedDagRunRecords(0, 1, { dagIds: [ids[0]] }))
        .items.map((r) => r.dagRun.dagId), [ids[0]]);
      const [instance] = await store.listTaskInstances(ids[1], 'run');
      await store.saveTaskInstance({ ...instance, dagId: ids[0], dagVersionId: null });
      const due = new Date(0);
      for (const id of ids) {
        await store.planDagRunDeadlines(id, 'run', new Date(), [{
          name: 'deadline', reference: { kind: 'dagrun_queued_at' }, intervalMs: 0,
          callbackKind: 'async', queue: 'default', deadlineAt: due, state: 'pending',
        }, {
          name: 'waiting', reference: { kind: 'dagrun_queued_at' }, intervalMs: 0,
          callbackKind: 'async', queue: 'default', deadlineAt: null, state: 'waiting',
        }]);
        await store.db.insertInto('task_triggers').values({
          trigger_id: randomUUID(), dag_id: id, run_id: 'run', task_id: 'work', map_index: -1,
          trigger_type: 'test', args_json: '{}', state: 'fired', event_json: '"ready"', error_json: null,
          timeout_at: null, lease_owner: null, lease_expires_at: null, created_at: due.toISOString(),
        }).execute();
      }
      const scope = { dagIds: [ids[1]] };
      assert.deepEqual((await store.listReadyDeferredDagRuns(new Date(), 1, scope)).map((r) => r.dagRun.dagId), [ids[1]]);
      assert.deepEqual((await store.listDueDagRunDeadlines('async', new Date(), 1, new Date(), scope))
        .map((r) => r.dagId), [ids[1]]);
      assert.deepEqual((await store.listWaitingDagRunDeadlines(undefined, 1, scope))
        .items.map((r) => r.dagId), [ids[1]]);
      await store.db.updateTable('dag_runs').set({ bundle_name: 'owned_' + ids[0] })
        .where('dag_id', '=', ids[0]).execute();
      assert.deepEqual((await store.listReadyDeferredDagRuns(new Date(), 1, {
        dagIds: [], bundleName: 'owned_' + ids[0],
      })).map((r) => r.dagRun.dagId), [ids[0]]);
    } finally {
      await Promise.all(schedulers.map((scheduler) => scheduler.stop()));
      await api.close();
      try { for (const id of ids) await store.deleteDagDefinition(id); } finally {
        await store.close();
        await rm(directory, { recursive: true, force: true });
      }
    }
  });
}
