import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import pg from 'pg';
import { sql } from 'kysely';
import {
  AirflowApiServer, Asset, createPostgresMetadataStore, createSqliteMetadataStore, DAG, LocalExecutor, task,
} from '../dist/index.js';

for (const dialect of ['sqlite', 'postgres']) {
  test(`${dialect} fences expired trigger, watcher and deadline executions`, {
    skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL,
  }, async () => {
    const directory = await mkdtemp(join(tmpdir(), 'airflow-trigger-leases-'));
    const schema = 'lease_' + randomUUID().replaceAll('-', '');
    const admin = dialect === 'postgres' ? new pg.Client({ connectionString: process.env.AIRFLOW_TEST_POSTGRES_URL }) : null;
    let postgresUrl;
    if (admin !== null) {
      await admin.connect();
      await admin.query(`CREATE SCHEMA "${schema}"`);
      const url = new URL(process.env.AIRFLOW_TEST_POSTGRES_URL);
      url.searchParams.set('options', [url.searchParams.get('options'), `-c search_path=${schema}`].filter(Boolean).join(' '));
      postgresUrl = url.href;
    }
    const store = dialect === 'sqlite'
      ? createSqliteMetadataStore(join(directory, 'metadata.db'))
      : createPostgresMetadataStore(postgresUrl);
    const dagId = 'trigger_' + randomUUID();
    const triggerId = randomUUID();
    const watcherId = randomUUID();
    const asset = new Asset('test://' + randomUUID());
    const oldOwner = randomUUID();
    const newOwner = randomUUID();
    const now = () => new Date();
    const until = () => new Date(Date.now() + 60_000);
    const expired = '2000-01-01T00:00:00.000Z';
    try {
      if (admin !== null) {
        const result = await sql`select current_schema() as schema`.execute(store.db);
        assert.equal(result.rows[0].schema, schema);
      }
      const dag = new DAG({ dagId, tasks: [task('work', () => 1)] });
      await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
      await store.db.updateTable('dag_runs').set({ state: 'running', end_date: null })
        .where('dag_id', '=', dagId).execute();
      await store.db.insertInto('task_triggers').values({
        trigger_id: triggerId, dag_id: dagId, run_id: 'run', task_id: 'work', map_index: -1,
        trigger_type: 'test', args_json: '{"value":{}}', state: 'waiting', event_json: null, error_json: null,
        timeout_at: null, lease_owner: null, lease_expires_at: null, created_at: now().toISOString(),
      }).execute();
      await store.createAssetEvent({ asset });
      await store.db.insertInto('asset_watchers').values({
        watcher_id: watcherId, asset_uri: asset.uri, asset_name: null, asset_extra_json: '{}',
        watcher_name: 'watch', trigger_type: 'test', args_json: '{"value":{}}', state: 'waiting',
        consecutive_failures: 0, next_attempt_at: null, error_json: null, lease_owner: null,
        lease_expires_at: null, created_at: now().toISOString(), updated_at: now().toISOString(),
      }).execute();
      await store.planDagRunDeadlines(dagId, 'run', now(), [{
        name: 'deadline', reference: { kind: 'dagrun_queued_at' }, intervalMs: 0,
        callbackKind: 'async', queue: 'default', deadlineAt: new Date(0), state: 'pending',
      }]);

      assert.ok(await store.claimTaskTriggerForExecution(triggerId, oldOwner, now(), until()));
      assert.ok(await store.claimAssetWatcherForExecution(watcherId, oldOwner, now(), until()));
      assert.ok(await store.claimDagRunDeadline(dagId, 'run', 'deadline', oldOwner, now(), until()));
      const future = new Date(Date.now() + 120_000);
      assert.equal(await store.claimDagRunDeadline(dagId, 'run', 'deadline', newOwner, future, until(), now()), null);
      assert.equal((await store.listDueDagRunDeadlines('async', future, 100, now()))
        .some((deadline) => deadline.dagId === dagId), false);
      await store.db.updateTable('task_triggers').set({ lease_expires_at: expired }).where('trigger_id', '=', triggerId).execute();
      await store.db.updateTable('asset_watchers').set({ lease_expires_at: expired }).where('watcher_id', '=', watcherId).execute();
      await store.db.updateTable('dag_run_deadlines').set({ lease_expires_at: expired })
        .where('dag_id', '=', dagId).where('run_id', '=', 'run').execute();

      assert.equal(await store.renewTaskTriggerLease(triggerId, oldOwner, until()), false);
      assert.equal(await store.fireTaskTrigger(triggerId, oldOwner, { stale: true }), false);
      assert.equal(await store.failTaskTrigger(triggerId, oldOwner, { name: 'Error', message: 'late', stack: null }), false);
      assert.equal(await store.renewAssetWatcherLease(watcherId, oldOwner, until()), false);
      assert.equal(await store.fireAssetWatcherEvent(watcherId, oldOwner, 'late'), false);
      await assert.rejects(store.setWatcherAssetStateStoreEntry(watcherId, oldOwner, 'cursor', 'late'), /lease is no longer active/);
      assert.equal(await store.finishAssetWatcherExecution(watcherId, oldOwner), false);
      assert.equal(await store.renewDagRunDeadlineLease(dagId, 'run', 'deadline', oldOwner, until()), false);
      assert.equal(await store.finishDagRunDeadline(dagId, 'run', 'deadline', oldOwner), false);

      assert.ok(await store.claimTaskTriggerForExecution(triggerId, newOwner, now(), until()));
      assert.ok(await store.claimAssetWatcherForExecution(watcherId, newOwner, now(), until()));
      assert.ok(await store.claimDagRunDeadline(dagId, 'run', 'deadline', newOwner, new Date(0), until(), now()));
      await store.releaseTaskTriggerExecution(triggerId, oldOwner);
      await store.releaseAssetWatcherExecution(watcherId, oldOwner);
      assert.equal(await store.releaseDagRunDeadline(dagId, 'run', 'deadline', oldOwner), false);
      assert.equal(await store.fireTaskTrigger(triggerId, oldOwner, 'late'), false);
      assert.equal(await store.fireAssetWatcherEvent(watcherId, oldOwner, 'late'), false);
      await assert.rejects(store.clearWatcherAssetStateStore(watcherId, oldOwner), /lease is no longer active/);
      assert.equal(await store.finishDagRunDeadline(dagId, 'run', 'deadline', oldOwner), false);
      await store.setWatcherAssetStateStoreEntry(watcherId, newOwner, 'cursor', 'current');
      assert.equal((await store.getWatcherAssetStateStoreEntry(watcherId, newOwner, 'cursor')).value, 'current');
      assert.equal(await store.fireTaskTrigger(triggerId, newOwner, { current: true }), true);
      assert.equal(await store.fireAssetWatcherEvent(watcherId, newOwner, 'current'), true);
      assert.equal(await store.finishAssetWatcherExecution(watcherId, newOwner), true);
      assert.equal(await store.finishDagRunDeadline(dagId, 'run', 'deadline', newOwner), true);
    } finally {
      try {
        await store.close();
      } finally {
        try {
          if (admin !== null) await admin.query(`DROP SCHEMA "${schema}" CASCADE`);
        } finally {
          await admin?.end();
          await rm(directory, { recursive: true, force: true });
        }
      }
    }
  });
}

for (const dialect of ['sqlite', 'postgres']) {
  test(`${dialect} rejects a previous token when the same worker reclaims a workload`, {
    skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL,
  }, async () => {
    const directory = await mkdtemp(join(tmpdir(), 'airflow-worker-lease-'));
    const store = dialect === 'sqlite'
      ? createSqliteMetadataStore(join(directory, 'metadata.db'))
      : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
    const dagId = 'worker_lease_' + randomUUID();
    const queue = 'queue_' + randomUUID();
    const workloadId = randomUUID();
    const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', executionApiToken: 'worker', logger: false });
    try {
      const dag = new DAG({ dagId, tasks: [task('work', () => 1)] });
      await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
      await store.enqueueTaskWorkload({
        workloadId, dagId, runId: 'run', taskId: 'work', mapIndex: -1, tryNumber: 1, queue,
        bundleName: 'bundle', bundleVersion: 'a'.repeat(64), payload: 'payload',
      });
      store.getDagBundleSnapshot = async () => ({ bundleName: 'bundle' });
      const claim = () => api.app.inject({
        method: 'POST', url: '/api/v2/execution/workloads/claim',
        headers: { authorization: 'Bearer worker' }, payload: { worker_id: 'same-worker', queue },
      });
      const first = await claim();
      assert.equal(first.statusCode, 200, first.body);
      await store.db.updateTable('task_workloads').set({ lease_expires_at: '2000-01-01T00:00:00.000Z' })
        .where('workload_id', '=', workloadId).execute();
      const second = await claim();
      assert.equal(second.statusCode, 200, second.body);
      const heartbeat = (token) => api.app.inject({
        method: 'POST', url: `/api/v2/execution/workloads/${workloadId}/heartbeat`,
        headers: { authorization: 'Bearer ' + token },
      });
      assert.equal((await heartbeat(first.json().leaseToken)).statusCode, 409);
      assert.equal((await heartbeat(second.json().leaseToken)).statusCode, 200);
    } finally {
      await api.close();
      try { await store.deleteDagDefinition(dagId); } finally {
        await store.close();
        await rm(directory, { recursive: true, force: true });
      }
    }
  });
}

test('stopping releases a deadline whose callback ignores cancellation', { timeout: 10_000 }, async () => {
  const { AsyncCallback, TriggererService } = await import('../dist/index.js');
  const store = createSqliteMetadataStore(':memory:');
  const triggerer = new TriggererService({ metadataStore: store });
  const dagId = 'deadline_' + randomUUID();
  try {
    const dag = new DAG({ dagId, tasks: [task('work', () => 1)] });
    const result = await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    await store.db.updateTable('dag_runs').set({ state: 'running', end_date: null })
      .where('dag_id', '=', dagId).execute();
    const due = new Date();
    await store.planDagRunDeadlines(dagId, 'run', due, [{
      name: 'deadline', reference: { kind: 'dagrun_queued_at' }, intervalMs: 0,
      callbackKind: 'async', queue: 'default', deadlineAt: due, state: 'pending',
    }]);
    const [deadline] = await store.listDueDagRunDeadlines('async', new Date());
    let started;
    const ready = new Promise((resolve) => { started = resolve; });
    const callback = new AsyncCallback(async () => {
      started();
      await new Promise(() => {});
    });
    assert.equal(await triggerer.dispatchDeadlineCallback({
      deadline, callback, context: { dag_run: result.dagRun, deadline: { name: 'deadline', deadline_time: due } },
    }), true);
    await ready;
    await triggerer.stop();
    const [released] = await store.listDueDagRunDeadlines('async', new Date());
    assert.equal(released.state, 'pending');
  } finally {
    await triggerer.stop();
    await store.close();
  }
});

test('stopping waits for an in-flight deadline claim and releases it', { timeout: 10_000 }, async () => {
  const { AsyncCallback, TriggererService } = await import('../dist/index.js');
  const store = createSqliteMetadataStore(':memory:');
  const triggerer = new TriggererService({ metadataStore: store, maxConcurrency: 1 });
  const dagId = 'deadline_' + randomUUID();
  let unblock;
  const gate = new Promise((resolve) => { unblock = resolve; });
  try {
    const dag = new DAG({ dagId, tasks: [task('work', () => 1)] });
    const result = await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    await store.db.updateTable('dag_runs').set({ state: 'running', end_date: null })
      .where('dag_id', '=', dagId).execute();
    const due = new Date();
    await store.planDagRunDeadlines(dagId, 'run', due, [{
      name: 'deadline', reference: { kind: 'dagrun_queued_at' }, intervalMs: 0,
      callbackKind: 'async', queue: 'default', deadlineAt: due, state: 'pending',
    }]);
    const [deadline] = await store.listDueDagRunDeadlines('async', new Date());
    let claimed;
    const claimReady = new Promise((resolve) => { claimed = resolve; });
    const claim = store.claimDagRunDeadline.bind(store);
    store.claimDagRunDeadline = async (...args) => {
      const record = await claim(...args);
      claimed();
      await gate;
      return record;
    };
    let calls = 0;
    const execution = {
      deadline, callback: new AsyncCallback(async () => { calls++; }),
      context: { dag_run: result.dagRun, deadline: { name: 'deadline', deadline_time: due } },
    };
    const dispatch = triggerer.dispatchDeadlineCallback(execution);
    await claimReady;
    assert.equal(triggerer.availableCapacity, 0);
    assert.equal(await triggerer.dispatchDeadlineCallback(execution), false);
    let stopped = false;
    const stopping = triggerer.stop().then(() => { stopped = true; });
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal(stopped, false);
    unblock();
    assert.equal(await dispatch, false);
    await stopping;
    assert.equal(calls, 0);
    assert.equal((await store.listDueDagRunDeadlines('async', new Date()))[0].state, 'pending');
  } finally {
    unblock();
    await triggerer.stop();
    await store.close();
  }
});
