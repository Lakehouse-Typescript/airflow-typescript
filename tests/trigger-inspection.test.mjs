import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import { Migrator } from 'kysely/migration';
import pg from 'pg';
import { metadataMigrationProvider } from '../dist/storage/migrations.js';
import { listTriggerInspections } from '../dist/storage/trigger-inspection.js';
import {
  AirflowApiServer, asset, AssetWatcher, AsyncCallback, createPostgresMetadataStore, createSqliteMetadataStore, DAG, LocalExecutor, task,
  eventTrigger, TriggererService, TriggerRegistry,
} from '../dist/index.js';

test('trigger inspection validates pagination and ordering', async () => {
  const store = createSqliteMetadataStore(':memory:');
  try {
    for (const options of [{ limit: -1 }, { limit: 10_001 }, { offset: -1 }, { offset: 0.5 }]) {
      await assert.rejects(listTriggerInspections(store.db, options), /Invalid trigger pagination/);
    }
    await assert.rejects(listTriggerInspections(store.db, { orderBy: ['unknown'] }), /Invalid trigger order_by/);
  } finally {
    await store.close();
  }
});

for (const dialect of ['sqlite', 'postgres']) {
  test(`${dialect} inspects task triggers and their lifecycle logs`, {
    skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL, timeout: 60_000,
  }, async () => {
    const store = dialect === 'sqlite' ? createSqliteMetadataStore(':memory:')
      : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
    const dagId = 'inspect_' + randomUUID();
    const owner = randomUUID();
    const wait = (id) => task(id, (context) => context.defer({ type: 'example.wait', args: { password: 'secret-value' } }));
    const dag = new DAG({ dagId, teamName: 'data', tasks: [wait('first'), wait('second')] });
    const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
    const get = (url, accept = 'application/json') => api.app.inject({ method: 'GET', url,
      headers: { authorization: 'Bearer test', accept } });
    try {
      await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
      const first = (await store.getTaskInstance(dagId, 'run', 'first')).trigger.id;
      const second = (await store.getTaskInstance(dagId, 'run', 'second')).trigger.id;
      const triggers = (await store.listTaskTriggersForExecution()).filter((item) => item.dagId === dagId);
      const firstId = triggers.find((item) => item.taskId === 'first').triggerId;
      const secondId = triggers.find((item) => item.taskId === 'second').triggerId;
      assert.equal((await api.app.inject({ method: 'GET', url: '/api/v2/triggers' })).statusCode, 401);
      const initial = await get(`/api/v2/triggers?dag_id=${dagId}&teams=data&kind=task&status=pending&order_by=-id`);
      assert.equal(initial.statusCode, 200, initial.body);
      assert.deepEqual(initial.json().triggers.map((item) => item.id), [second, first].sort((a, b) => b - a));
      assert.doesNotMatch(initial.body, /secret-value|password/);
      assert.equal((await get(`/api/v2/triggers?dag_id=${dagId}&kind=callback`)).json().total_entries, 0);
      assert.equal((await get(`/api/v2/triggers?dag_id=${dagId}&teams=other`)).json().total_entries, 0);
      assert.equal((await get('/api/v2/triggers?status=invalid')).statusCode, 400);
      assert.equal((await get('/api/v2/triggers?order_by=invalid')).statusCode, 400);
      assert.equal((await get('/api/v2/triggers/999999999')).statusCode, 404);
      await store.heartbeatComponent({ instanceId: owner, component: 'triggerer', hostname: 'worker' });
      await store.claimTaskTriggerForExecution(firstId, owner, new Date(), new Date(Date.now() + 60_000));
      assert.equal(await store.writeTaskTriggerLog(firstId, 'stale', 'Stale message'), false);
      await assert.rejects(store.writeTaskTriggerLog(firstId, owner, ''), /1 to 8192/);
      assert.equal(await store.writeTaskTriggerLog(firstId, owner, 'Checking source'), true);
      let detail = (await get(`/api/v2/triggers/${first}`)).json();
      assert.equal(detail.status, 'running');
      assert.equal(detail.triggerer_hostname, 'worker');
      assert.equal(detail.task_instance.task_id, 'first');
      assert.equal(detail.team_name, 'data');
      const logs = (await get(`/api/v2/triggers/${first}/logs`)).json();
      assert.match(logs.content.join('\n'), /Trigger created/);
      assert.match(logs.content.join('\n'), /Trigger claimed/);
      assert.match(logs.content.join('\n'), /Checking source/);
      assert.ok(logs.continuation_token);
      assert.equal(await store.writeTaskTriggerLog(firstId, owner, 'Source updated'), true);
      const nextLogs = (await get(`/api/v2/triggers/${first}/logs?token=${logs.continuation_token}`)).json();
      assert.equal(nextLogs.content.length, 1);
      assert.match(nextLogs.content[0], /Source updated$/);
      assert.ok(nextLogs.continuation_token);
      assert.deepEqual((await get(`/api/v2/triggers/${first}/logs?token=${nextLogs.continuation_token}`)).json().content, []);
      assert.equal((await get(`/api/v2/triggers/${first}/logs?token=invalid`)).statusCode, 400);
      await store.stopComponentHeartbeat(owner);
      detail = (await get(`/api/v2/triggers/${first}`)).json();
      assert.equal(detail.status, 'orphaned');
      await store.heartbeatComponent({ instanceId: owner, component: 'triggerer', hostname: 'worker' });
      await store.releaseTaskTriggerExecution(firstId, owner);
      assert.equal(await store.writeTaskTriggerLog(firstId, owner, 'Late message'), false);
      assert.deepEqual((await get(`/api/v2/triggers/${first}/logs?token=${logs.continuation_token}`)).json(),
        { content: [], continuation_token: null });
      await store.claimTaskTriggerForExecution(firstId, owner, new Date(), new Date(Date.now() + 60_000));
      await store.fireTaskTrigger(firstId, owner, { ready: true });
      await store.claimTaskTriggerForExecution(secondId, owner, new Date(), new Date(Date.now() + 60_000));
      await store.failTaskTrigger(secondId, owner, { name: 'Error', message: 'secret-value', stack: null });
      detail = (await get(`/api/v2/triggers/${second}`)).json();
      assert.equal(detail.status, 'failing');
      assert.equal((await get(`/api/v2/triggers?dag_id=${dagId}&status=failing`)).json().total_entries, 1);
      assert.equal(detail.consecutive_failures, 1);
      assert.equal(detail.last_error, 'Error: [redacted]');
      assert.ok(detail.last_failed_at);
      assert.ok((await get(`/api/v2/triggers/${first}`)).json().last_event_at);
      const ndjson = await get(`/api/v2/triggers/${second}/logs?tail_lines=1`, 'application/x-ndjson');
      assert.match(ndjson.body, /Trigger failed/);
      assert.doesNotMatch(ndjson.body, /secret-value/);
      assert.equal(ndjson.headers['content-type'].startsWith('application/x-ndjson'), true);
      const restricted = new AirflowApiServer({ metadataStore: store, logger: false, authManager: {
        authenticate: () => ({ username: 'reader' }),
        authorizeRequest: (_user, request) => !request.path.includes('/taskInstances/first') && !request.path.includes('/logs/'),
      } });
      try {
        const visible = await restricted.app.inject({ method: 'GET', url: `/api/v2/triggers?dag_id=${dagId}` });
        assert.equal(visible.statusCode, 200, visible.body);
        assert.deepEqual(visible.json().triggers.map((item) => item.id), [second]);
        assert.equal((await restricted.app.inject({ method: 'GET', url: `/api/v2/triggers/${first}` })).statusCode, 404);
        assert.equal((await restricted.app.inject({ method: 'GET', url: `/api/v2/triggers/${second}` })).statusCode, 200);
        assert.equal((await restricted.app.inject({ method: 'GET', url: `/api/v2/triggers/${second}/logs` })).statusCode, 404);
      } finally { await restricted.close(); }
    } finally {
      await api.close();
      try { await store.deleteDagDefinition(dagId); } finally { await store.close(); }
    }
  });
}

for (const dialect of ['sqlite', 'postgres']) {
  test(`${dialect} migrates existing trigger IDs into the shared sequence`, {
    skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL, timeout: 60_000,
  }, async () => {
    const schema = 'trigger_ids_' + randomUUID().replaceAll('-', '');
    const admin = dialect === 'postgres' ? new pg.Client({ connectionString: process.env.AIRFLOW_TEST_POSTGRES_URL }) : null;
    let url = process.env.AIRFLOW_TEST_POSTGRES_URL;
    if (admin !== null) {
      await admin.connect();
      await admin.query(`CREATE SCHEMA "${schema}"`);
      const parsed = new URL(url);
      parsed.searchParams.set('options', [parsed.searchParams.get('options'), `-c search_path=${schema}`].filter(Boolean).join(' '));
      url = parsed.href;
    }
    const store = dialect === 'sqlite' ? createSqliteMetadataStore(':memory:') : createPostgresMetadataStore(url);
    const source = asset(`test://${schema}`, { watchers: [new AssetWatcher('watch', eventTrigger('example.watch'))] });
    const makeDag = (id) => new DAG({ dagId: id, tasks: [task('wait', (context) =>
      context.defer({ type: 'example.wait', args: {} }))] });
    try {
      const dag = makeDag('first');
      await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
      await store.registerAssets([source.toDefinition()]);
      await store.syncAssetWatcherDefinitions([source.toDefinition()]);
      const firstId = (await store.getTaskInstance('first', 'run', 'wait')).trigger.id;
      const migrator = new Migrator({ db: store.db, provider: metadataMigrationProvider,
        ...(admin === null ? {} : { migrationTableSchema: schema }) });
      assert.equal((await migrator.migrateTo('20261215_0061_task_trigger_logs')).error, undefined);
      assert.equal((await migrator.migrateToLatest()).error, undefined);
      assert.equal((await store.getTaskInstance('first', 'run', 'wait')).trigger.id, firstId);
      await new LocalExecutor({ metadataStore: store }).run(makeDag('second'), { runId: 'run' });
      const secondId = (await store.getTaskInstance('second', 'run', 'wait')).trigger.id;
      const ids = await store.db.selectFrom('trigger_api_ids').selectAll().execute();
      assert.equal(ids.length, 3);
      assert.equal(new Set(ids.map((item) => item.api_id)).size, 3);
      assert.ok(secondId > firstId);
      await store.planDagRunDeadlines('first', 'run', new Date(), [{ name: 'alert',
        reference: { kind: 'dagrun_queued_at' }, intervalMs: 0, callbackKind: 'async', queue: 'default',
        deadlineAt: new Date(0), state: 'pending' }]);
      await store.claimDagRunDeadline('first', 'run', 'alert', randomUUID(), new Date(), new Date(Date.now() + 60_000));
      assert.equal((await migrator.migrateTo('20261215_0062_shared_trigger_ids')).error, undefined);
      assert.equal((await migrator.migrateToLatest()).error, undefined);
      const callback = await store.db.selectFrom('trigger_api_ids').selectAll().where('callback_id', 'is not', null).execute();
      assert.equal(callback.length, 1);
      assert.equal((await store.getTaskInstance('first', 'run', 'wait')).trigger.id, firstId);
    } finally {
      await store.close();
      if (admin !== null) {
        try { await admin.query(`DROP SCHEMA "${schema}" CASCADE`); } finally { await admin.end(); }
      }
    }
  });
}

test('migration restores trigger references for existing deferred tasks', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const dag = new DAG({ dagId: 'legacy_trigger', tasks: [task('wait', (context) =>
    context.defer({ type: 'example.wait', args: {} }))] });
  try {
    await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    const original = (await store.getTaskInstance(dag.dagId, 'run', 'wait')).trigger.id;
    const migrator = new Migrator({ db: store.db, provider: metadataMigrationProvider });
    assert.equal((await migrator.migrateTo('20261215_0060_dag_run_logical_date_index')).error, undefined);
    await store.db.updateTable('task_instances').set({ trigger_api_id: null, trigger_type: null,
      trigger_created_at: null, triggerer_instance_id: null }).execute();
    assert.equal((await migrator.migrateToLatest()).error, undefined);
    assert.equal((await store.getTaskInstance(dag.dagId, 'run', 'wait')).trigger.id, original);
    const logs = await store.db.selectFrom('task_trigger_logs').selectAll().execute();
    assert.equal(logs.length, 1);
    assert.equal(logs[0].event, 'created');
  } finally { await store.close(); }
});

test('custom trigger runtimes can write durable log messages', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const registry = new TriggerRegistry().register('example.logged', () => ({
    async run(_signal, logs) {
      assert.equal(await logs.write('Source ready'), true);
      return { ready: true };
    },
  }));
  const dag = new DAG({ dagId: 'logged_trigger', tasks: [task('wait', (context) =>
    context.defer({ type: 'example.logged', args: {} }))] });
  const triggerer = new TriggererService({ metadataStore: store, triggerRegistry: registry });
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
  try {
    await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    const id = (await store.getTaskInstance(dag.dagId, 'run', 'wait')).trigger.id;
    await triggerer.runOnce();
    let rows = [];
    for (let attempt = 0; attempt < 100; attempt++) {
      rows = await store.db.selectFrom('task_trigger_logs').selectAll().execute();
      if (rows.some((row) => row.event === 'fired')) break;
      await delay(20);
    }
    assert.ok(rows.some((row) => row.event === 'fired'));
    const response = await api.app.inject({ method: 'GET', url: `/api/v2/triggers/${id}/logs`,
      headers: { authorization: 'Bearer test' } });
    assert.match(response.json().content.join('\n'), /Source ready/);
  } finally { await triggerer.stop(); await api.close(); await store.close(); }
});

test('event trigger runtimes can write durable log messages', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const source = asset('test://logged-watcher', { watchers: [new AssetWatcher('watch', eventTrigger('example.logged'))] });
  const registry = new TriggerRegistry().registerEvent('example.logged', () => ({
    async *run(_signal, logs) {
      assert.equal(await logs.write('Reading queue'), true);
      yield { ready: true };
    },
  }));
  const triggerer = new TriggererService({ metadataStore: store, triggerRegistry: registry });
  try {
    await store.registerAssets([source.toDefinition()]);
    await store.syncAssetWatcherDefinitions([source.toDefinition()]);
    await triggerer.runOnce();
    let logs = [];
    for (let attempt = 0; attempt < 100; attempt++) {
      logs = await store.db.selectFrom('asset_watcher_trigger_logs').selectAll().execute();
      if (logs.some((row) => row.event === 'fired')) break;
      await delay(20);
    }
    assert.ok(logs.some((row) => row.event === 'fired'));
    assert.ok(logs.some((row) => row.message === 'Reading queue'));
  } finally { await triggerer.stop(); await store.close(); }
});

test('live triggerer heartbeats identify executions with separate lease tokens', { timeout: 15_000 }, async () => {
  const store = createSqliteMetadataStore(':memory:');
  const source = asset('test://live-watcher', { watchers: [new AssetWatcher('watch', eventTrigger('live.event'))] });
  const dag = new DAG({ dagId: 'live_triggers', schedule: source, tasks: [task('wait', (context) =>
    context.defer({ type: 'live.task', args: {} }))] });
  const waiting = (signal) => new Promise((resolve) => {
    if (signal.aborted) resolve(null);
    else signal.addEventListener('abort', () => resolve(null), { once: true });
  });
  const registry = new TriggerRegistry().register('live.task', () => ({ run: waiting }))
    .registerEvent('live.event', () => ({ async *run(signal) { await waiting(signal); } }));
  const triggerer = new TriggererService({ metadataStore: store, triggerRegistry: registry });
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
  const get = (url) => api.app.inject({ method: 'GET', url, headers: { authorization: 'Bearer test' } });
  try {
    await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    await store.syncAssetWatcherDefinitions([source.toDefinition()]);
    await store.planDagRunDeadlines(dag.dagId, 'run', new Date(), [{ name: 'alert',
      reference: { kind: 'dagrun_queued_at' }, intervalMs: 0, callbackKind: 'async', queue: 'default',
      deadlineAt: new Date(0), state: 'pending' }]);
    await triggerer.runOnce();
    const [deadline] = await store.listDueDagRunDeadlines('async');
    assert.ok(deadline);
    await triggerer.dispatchDeadlineCallback({ deadline, callback: new AsyncCallback(() => new Promise(() => {})),
      context: { dag_run: {}, deadline: { name: 'alert', deadline_time: new Date(0) } } });
    const response = await get('/api/v2/triggers?status=running');
    assert.equal(response.statusCode, 200, response.body);
    assert.deepEqual(response.json().triggers.map((item) => item.kind).sort(), ['asset_watcher', 'callback', 'task']);
    assert.ok(response.json().triggers.every((item) => item.triggerer_hostname));
    const taskRow = await store.db.selectFrom('task_triggers').select(['lease_owner', 'triggerer_instance_id']).executeTakeFirstOrThrow();
    assert.notEqual(taskRow.lease_owner, taskRow.triggerer_instance_id);
  } finally { await triggerer.stop(); await api.close(); await store.close(); }
});

for (const dialect of ['sqlite', 'postgres']) {
  test(`${dialect} inspects async deadline callbacks across retries`, {
    skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL, timeout: 60_000,
  }, async () => {
    const store = dialect === 'sqlite' ? createSqliteMetadataStore(':memory:')
      : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
    const dagId = 'callback_' + randomUUID();
    const dag = new DAG({ dagId, teamName: 'operations', tasks: [task('work', () => 1)] });
    const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
    const get = (url) => api.app.inject({ method: 'GET', url, headers: { authorization: 'Bearer test' } });
    try {
      await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
      await store.planDagRunDeadlines(dagId, 'run', new Date(), [{ name: 'alert',
        reference: { kind: 'dagrun_queued_at' }, intervalMs: 0, callbackKind: 'async', queue: 'alerts',
        deadlineAt: new Date(0), state: 'pending' }]);
      assert.equal((await get(`/api/v2/triggers?dag_id=${dagId}&kind=callback`)).json().total_entries, 0);
      const owner = randomUUID();
      await store.heartbeatComponent({ instanceId: owner, component: 'triggerer', hostname: 'callback-worker' });
      await store.claimDagRunDeadline(dagId, 'run', 'alert', owner, new Date(), new Date(Date.now() + 60_000));
      let response = await get(`/api/v2/triggers?dag_id=${dagId}&kind=callback&teams=operations`);
      assert.equal(response.statusCode, 200, response.body);
      const trigger = response.json().triggers[0];
      assert.equal(trigger.kind, 'callback');
      assert.equal(trigger.status, 'running');
      assert.equal(trigger.queue, 'alerts');
      assert.equal(trigger.callback.dag_run_id, 'run');
      assert.equal(trigger.task_instance, null);
      const logs = (await get(`/api/v2/triggers/${trigger.id}/logs`)).json();
      assert.match(logs.content.join('\n'), /Trigger claimed/);
      await store.retryDagRunDeadline(dagId, 'run', 'alert', owner, new Date(0), { name: 'Error', message: 'private', stack: null });
      assert.equal((await get(`/api/v2/triggers/${trigger.id}`)).json().status, 'pending');
      await store.claimDagRunDeadline(dagId, 'run', 'alert', owner, new Date(), new Date(Date.now() + 60_000));
      const retry = (await get(`/api/v2/triggers/${trigger.id}`)).json();
      assert.equal(retry.status, 'failing');
      assert.equal(retry.consecutive_failures, 1);
      assert.doesNotMatch(JSON.stringify(retry), /private/);
      const restricted = new AirflowApiServer({ metadataStore: store, logger: false, authManager: {
        authenticate: () => ({ username: 'reader' }),
        authorizeRequest: (_user, request) => !request.path.includes('/dagRuns/'),
      } });
      try {
        assert.equal((await restricted.app.inject({ method: 'GET', url: `/api/v2/triggers/${trigger.id}` })).statusCode, 404);
      } finally { await restricted.close(); }
      await store.finishDagRunDeadline(dagId, 'run', 'alert', owner);
      assert.equal((await get(`/api/v2/triggers/${trigger.id}`)).statusCode, 404);
    } finally {
      await api.close();
      try { await store.deleteDagDefinition(dagId); } finally { await store.close(); }
    }
  });
}

for (const dialect of ['sqlite', 'postgres']) {
  test(`${dialect} inspects asset watcher triggers with shared IDs and scoped access`, {
    skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL, timeout: 60_000,
  }, async () => {
    const store = dialect === 'sqlite' ? createSqliteMetadataStore(':memory:')
      : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
    const suffix = randomUUID();
    const dagId = 'watcher_' + suffix;
    const uri = `test://${suffix}`;
    const source = asset(uri, { name: 'Orders', watchers: [new AssetWatcher('watch', eventTrigger('example.watch', { secret: 'hidden' }))] });
    const dag = new DAG({ dagId, schedule: source, tasks: [task('wait', (context) =>
      context.defer({ type: 'example.wait', args: {} }))] });
    const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
    const get = (url) => api.app.inject({ method: 'GET', url, headers: { authorization: 'Bearer test' } });
    try {
      await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
      await store.syncAssetWatcherDefinitions([source.toDefinition()]);
      const assetId = (await store.getAssetRecordByUri(uri)).assetId;
      const taskId = (await store.getTaskInstance(dagId, 'run', 'wait')).trigger.id;
      const mapping = await store.db.selectFrom('trigger_api_ids').selectAll()
        .where('asset_watcher_id', 'is not', null).execute();
      const row = await store.db.selectFrom('asset_watchers').select('watcher_id').where('asset_uri', '=', uri).executeTakeFirstOrThrow();
      const id = mapping.find((item) => item.asset_watcher_id === row.watcher_id).api_id;
      assert.notEqual(id, taskId);
      let response = await get(`/api/v2/triggers?kind=asset_watcher&asset_id=${assetId}&scheduled_dag_id=${dagId}`);
      assert.equal(response.statusCode, 200, response.body);
      assert.equal(response.json().total_entries, 1);
      const detail = response.json().triggers[0];
      assert.equal(detail.id, id);
      assert.equal(detail.task_instance, null);
      assert.deepEqual(detail.asset_watchers, [{ asset_id: assetId, asset_name: 'Orders', asset_uri: uri,
        watcher_name: 'watch', scheduled_dag_ids: [dagId] }]);
      assert.doesNotMatch(response.body, /hidden|secret/);
      const owner = randomUUID();
      await store.heartbeatComponent({ instanceId: owner, component: 'triggerer', hostname: 'watch-worker' });
      await store.claimAssetWatcherForExecution(row.watcher_id, owner, new Date(), new Date(Date.now() + 60_000));
      assert.equal(await store.writeAssetWatcherTriggerLog(row.watcher_id, 'stale', 'Late'), false);
      assert.equal(await store.writeAssetWatcherTriggerLog(row.watcher_id, owner, 'Checking queue'), true);
      await store.fireAssetWatcherEvent(row.watcher_id, owner, { ready: true });
      response = await get(`/api/v2/triggers/${id}/logs`);
      assert.match(response.body, /Checking queue/);
      assert.match(response.body, /Trigger fired/);
      assert.equal((await get(`/api/v2/triggers/${id}`)).json().status, 'running');
      await store.failAssetWatcherExecution(row.watcher_id, owner, { name: 'Error', message: 'hidden', stack: null });
      assert.equal((await get(`/api/v2/triggers/${id}`)).json().status, 'failing');
      const restricted = new AirflowApiServer({ metadataStore: store, logger: false, authManager: {
        authenticate: () => ({ username: 'reader' }),
        authorizeRequest: (_user, request) => !request.path.startsWith('/api/v2/assets/'),
      } });
      try {
        assert.equal((await restricted.app.inject({ method: 'GET', url: `/api/v2/triggers/${id}` })).statusCode, 404);
        assert.equal((await restricted.app.inject({ method: 'GET', url: `/api/v2/triggers?asset_id=${assetId}` })).json().total_entries, 0);
      } finally { await restricted.close(); }
    } finally {
      await api.close();
      try {
        await store.deleteDagDefinition(dagId);
        await store.db.deleteFrom('asset_watchers').where('asset_uri', '=', uri).execute();
      } finally { await store.close(); }
    }
  });
}
