import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import {
  AirflowApiServer, createPostgresMetadataStore, createSqliteMetadataStore, DAG, LocalExecutor, SchedulerService, task,
} from '../dist/index.js';

for (const dialect of ['sqlite', 'postgres']) {
  test(`${dialect} admits other DAGs past a blocked queue spanning multiple pages`, {
    skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL, timeout: 60_000,
  }, async () => {
    const directory = await mkdtemp(join(tmpdir(), 'airflow-admission-'));
    const store = dialect === 'sqlite'
      ? createSqliteMetadataStore(join(directory, 'metadata.db'))
      : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
    const [a, b] = ['a_' + randomUUID(), 'b_' + randomUUID()];
    let start;
    const started = new Promise((resolve) => { start = resolve; });
    let release;
    const gate = new Promise((resolve) => { release = resolve; });
    const dags = [
      new DAG({ dagId: a, maxActiveRuns: 1, tasks: [task('work', async () => { start(); await gate; })] }),
      new DAG({ dagId: b, tasks: [task('work', () => 'done')] }),
    ];
    const scheduler = new SchedulerService({ dags, metadataStore: store, maxActiveRuns: 2 });
    const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
    const create = async (dagId, runId) => {
      const response = await api.app.inject({
        method: 'POST', url: `/api/v2/dags/${dagId}/dagRuns`, headers: { authorization: 'Bearer test' },
        payload: { dag_run_id: runId, logical_date: null, conf: {} },
      });
      assert.equal(response.statusCode, 200, response.body);
    };
    try {
      await scheduler.runOnce();
      await create(a, 'active');
      await scheduler.runOnce();
      await started;
      await create(a, 'queued');
      const row = await store.db.selectFrom('dag_runs').selectAll()
        .where('dag_id', '=', a).where('run_id', '=', 'queued').executeTakeFirstOrThrow();
      const { id: _id, ...template } = row;
      const copies = Array.from({ length: 105 }, (_, index) => ({ ...template, run_id: 'queued_' + index }));
      await store.db.insertInto('dag_runs').values(copies).execute();
      await store.db.insertInto('dag_run_deadline_plans').values(
        ['queued', ...copies.map((item) => item.run_id)].map((runId) => ({
          dag_id: a, run_id: runId, planned_at: new Date().toISOString(),
        })),
      ).onConflict((conflict) => conflict.columns(['dag_id', 'run_id']).doNothing()).execute();
      await create(b, 'ready');
      await scheduler.runOnce();
      assert.equal((await store.getDagRun(a, 'queued')).state, 'queued');
      assert.notEqual((await store.getDagRun(b, 'ready')).state, 'queued');
      release();
      await scheduler.stop();
      assert.equal((await store.getDagRun(b, 'ready')).state, 'success');
    } finally {
      release();
      await scheduler.stop();
      await api.close();
      try { await store.deleteDagDefinition(a); await store.deleteDagDefinition(b); } finally {
        await store.close();
        await rm(directory, { recursive: true, force: true });
      }
    }
  });
}

for (const dialect of ['sqlite', 'postgres']) {
  test(`${dialect} recovers other runs while a remote workload is cancelling`, {
    skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL, timeout: 30_000,
  }, async () => {
    const directory = await mkdtemp(join(tmpdir(), 'airflow-recovery-fairness-'));
    const store = dialect === 'sqlite'
      ? createSqliteMetadataStore(join(directory, 'metadata.db'))
      : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
    const ids = ['a_' + randomUUID(), 'b_' + randomUUID()];
    const dags = ids.map((dagId) => new DAG({ dagId, tasks: [task('work', () => 'done')] }));
    const scheduler = new SchedulerService({ dags, metadataStore: store, maxActiveRuns: 1 });
    try {
      for (const dag of dags) {
        await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
        await store.db.updateTable('dag_runs').set({ state: 'running', end_date: null })
          .where('dag_id', '=', dag.dagId).execute();
        const lease = await store.claimDagRunExecutionLease(dag.dagId, 'run', 'running');
        assert.ok(lease);
        if (dag.dagId === ids[0]) {
          const queue = 'queue_' + randomUUID();
          const workload = {
            workloadId: randomUUID(), dagId: dag.dagId, runId: 'run', taskId: 'work', mapIndex: -1,
            tryNumber: 1, queue, bundleName: 'bundle', bundleVersion: 'a'.repeat(64),
            payload: 'payload', executionLease: lease,
          };
          await store.enqueueTaskWorkload(workload);
          const now = new Date();
          await store.claimNextTaskWorkload('worker', queue, now, new Date(+now + 60_000));
        }
        await store.expireDagRunExecutionLease(dag.dagId, 'run', lease);
      }
      await scheduler.runOnce();
      await scheduler.stop();
      assert.equal((await store.getDagRun(ids[0], 'run')).state, 'running');
      assert.equal((await store.getDagRun(ids[1], 'run')).state, 'success');
    } finally {
      await scheduler.stop();
      try { for (const id of ids) await store.deleteDagDefinition(id); } finally {
        await store.close();
        await rm(directory, { recursive: true, force: true });
      }
    }
  });
}

for (const dialect of ['sqlite', 'postgres']) {
  test(`${dialect} resumes another run while a deferred run is owned elsewhere`, {
    skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL, timeout: 30_000,
  }, async () => {
    const directory = await mkdtemp(join(tmpdir(), 'airflow-deferred-fairness-'));
    const store = dialect === 'sqlite'
      ? createSqliteMetadataStore(join(directory, 'metadata.db'))
      : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
    const ids = ['a_' + randomUUID(), 'b_' + randomUUID()];
    const dags = ids.map((dagId) => new DAG({
      dagId, tasks: [task('work', ({ triggerEvent }) => triggerEvent ?? 'initial')],
    }));
    const scheduler = new SchedulerService({ dags, metadataStore: store, maxActiveRuns: 1 });
    let lease;
    try {
      for (const dag of dags) {
        await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
        await store.db.updateTable('dag_runs').set({ state: 'running', end_date: null })
          .where('dag_id', '=', dag.dagId).execute();
        await store.db.updateTable('task_instances').set({ state: 'deferred', end_date: null, result_json: null })
          .where('dag_id', '=', dag.dagId).execute();
        await store.db.insertInto('task_triggers').values({
          trigger_id: randomUUID(), dag_id: dag.dagId, run_id: 'run', task_id: 'work', map_index: -1,
          trigger_type: 'test', args_json: '{"value":{}}', state: 'fired', event_json: '{"value":"ready"}', error_json: null,
          timeout_at: null, lease_owner: null, lease_expires_at: null, created_at: new Date().toISOString(),
        }).execute();
      }
      lease = await store.claimDagRunExecutionLease(ids[0], 'run', 'running');
      assert.ok(lease);
      await scheduler.runOnce();
      await scheduler.stop();
      assert.equal((await store.getDagRun(ids[0], 'run')).state, 'running');
      assert.equal((await store.getDagRun(ids[1], 'run')).state, 'success');
      assert.equal((await store.listTaskInstances(ids[1], 'run'))[0].result, 'ready');
    } finally {
      await scheduler.stop();
      if (lease) await store.releaseDagRunExecutionLease(ids[0], 'run', lease);
      try { for (const id of ids) await store.deleteDagDefinition(id); } finally {
        await store.close();
        await rm(directory, { recursive: true, force: true });
      }
    }
  });
}
