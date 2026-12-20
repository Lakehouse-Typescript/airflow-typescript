import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { chmod, mkdir, mkdtemp, readdir, rm, stat, writeFile } from 'node:fs/promises';
import { createServer } from 'node:http';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import test from 'node:test';
import {
  AirflowApiServer, createPostgresMetadataStore, createSqliteMetadataStore, DAG, DagDirectorySource,
  DagProcessorService, ExecutionApiTaskRunner, LocalExecutor, SchedulerService, TaskWorkerService, task,
} from '../dist/index.js';

async function makeWritable(directory) {
  await chmod(directory, 0o755);
  for (const entry of await readdir(directory, { withFileTypes: true })) {
    if (entry.isDirectory()) await makeWritable(join(directory, entry.name));
  }
}

for (const dialect of ['sqlite', 'postgres']) {
  test(`${dialect} fences released workload and connection test leases`, {
    skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL,
  }, async () => {
    const directory = await mkdtemp(join(tmpdir(), 'airflow-release-'));
    const store = dialect === 'sqlite' ? createSqliteMetadataStore(join(directory, 'metadata.db'))
      : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
    const dagId = 'release_' + randomUUID();
    const queue = 'queue_' + randomUUID();
    const workloadId = randomUUID();
    const hash = 'a'.repeat(64);
    const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', executionApiToken: 'worker', logger: false });
    const post = (path, token, payload) => api.app.inject({
      method: 'POST', url: '/api/v2/execution/workloads/' + path,
      headers: { authorization: 'Bearer ' + token }, ...(payload === undefined ? {} : { payload }),
    });
    try {
      const dag = new DAG({ dagId, tasks: [task('work', () => 1)] });
      await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
      await store.enqueueTaskWorkload({
        workloadId, dagId, runId: 'run', taskId: 'work', mapIndex: -1, tryNumber: 1, queue,
        bundleName: 'bundle', bundleVersion: 'a'.repeat(64), payload: 'payload',
      });
      store.getDagBundleSnapshot = async () => ({ bundleName: 'bundle' });
      const claim = () => post('claim', 'worker', { worker_id: 'same-worker', queue });
      const first = await claim();
      assert.equal(first.statusCode, 200, first.body);
      const oldToken = first.json().leaseToken;
      assert.equal((await post(workloadId + '/release', 'invalid')).statusCode, 401);
      assert.equal((await post(workloadId + '/release', oldToken)).statusCode, 204);
      assert.equal((await store.getTaskWorkload(workloadId)).state, 'queued');
      const second = await claim();
      assert.equal(second.statusCode, 200, second.body);
      assert.equal((await post(workloadId + '/release', oldToken)).statusCode, 409);
      assert.equal((await post(workloadId + '/heartbeat', oldToken)).statusCode, 409);
      await store.db.updateTable('task_workloads').set({ state: 'cancelling' })
        .where('workload_id', '=', workloadId).execute();
      assert.equal((await post(workloadId + '/release', second.json().leaseToken)).statusCode, 204);
      assert.equal((await store.getTaskWorkload(workloadId)).state, 'cancelled');

      await store.enqueueConnectionTestRequest({ connectionId: 'test', connType: 'custom' }, hash, false, queue);
      const claimConnection = () => post('connection-tests/claim', 'worker', { worker_id: 'same-worker', queue });
      const connection = await claimConnection();
      assert.equal(connection.statusCode, 200, connection.body);
      const { connectionTest, leaseToken } = connection.json();
      const path = 'connection-tests/' + connectionTest.requestId;
      assert.equal((await post(path + '/release', 'invalid')).statusCode, 401);
      assert.equal((await post(path + '/release', leaseToken)).statusCode, 204);
      assert.equal((await store.getConnectionTestRequest(hash)).state, 'queued');
      const next = await claimConnection();
      assert.equal(next.statusCode, 200, next.body);
      assert.equal((await post(path + '/release', leaseToken)).statusCode, 409);
      assert.equal((await post(path + '/result', leaseToken, { status: true, message: 'late' })).statusCode, 409);
      assert.equal((await post(path + '/result', next.json().leaseToken, { status: true, message: 'ok' })).statusCode, 204);
    } finally {
      await api.close();
      try {
        await store.db.deleteFrom('connection_test_requests').where('queue', '=', queue).execute();
        await store.deleteDagDefinition(dagId);
      } finally {
        await store.close();
        await rm(directory, { recursive: true, force: true });
      }
    }
  });
}

test('worker shutdown requeues a running process for a replacement worker', { timeout: 40_000 }, async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airflow-worker-stop-'));
  const root = join(directory, 'dags');
  const cache = join(directory, 'cache');
  const marker = join(directory, 'started');
  const dagId = 'shutdown_' + randomUUID();
  const store = createSqliteMetadataStore(join(directory, 'metadata.db'));
  const processor = new DagProcessorService({
    dagSource: new DagDirectorySource({ rootDir: root, bundleCacheDir: cache }), metadataStore: store,
  });
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'worker', executionApiToken: 'worker', logger: false });
  let scheduler, worker, replacement;
  try {
    await mkdir(root);
    await writeFile(join(root, 'dag.mjs'), `
      import { DAG, task } from ${JSON.stringify(new URL('../dist/index.js', import.meta.url).href)};
      import { writeFile } from 'node:fs/promises';
      const work = task('work', async () => {
        try { await writeFile(${JSON.stringify(marker)}, 'started', { flag: 'wx' }); }
        catch (error) { if (error.code === 'EEXIST') return 'recovered'; throw error; }
        await new Promise(() => {});
      });
      export const dag = new DAG({ dagId: ${JSON.stringify(dagId)}, tasks: [work] });
    `);
    await processor.runOnce();
    const response = await api.app.inject({
      method: 'POST', url: `/api/v2/dags/${dagId}/dagRuns`,
      headers: { authorization: 'Bearer worker' }, payload: { dag_run_id: 'run', logical_date: null },
    });
    assert.equal(response.statusCode, 200, response.body);
    const apiUrl = await api.app.listen({ host: '127.0.0.1', port: 0 });
    const options = { apiUrl, executionApiToken: 'worker', bundleRoot: root, pollIntervalMs: 25 };
    worker = new TaskWorkerService({ ...options, shutdownGracePeriodMs: 0 });
    worker.start();
    scheduler = new SchedulerService({
      metadataStore: store, useSerializedDagDefinitions: true, bundleCacheDir: cache,
      taskRunner: new ExecutionApiTaskRunner({ apiUrl, apiToken: 'worker', pollIntervalMs: 25 }),
    });
    await scheduler.runOnce();
    for (let i = 0; i < 400; i++) {
      if (await stat(marker).then(() => true, () => false)) break;
      await delay(25);
    }
    if (!await stat(marker).then(() => true, () => false)) {
      throw new Error(JSON.stringify({
        run: await store.getDagRun(dagId, 'run'),
        tasks: await store.listTaskInstances(dagId, 'run'),
        workloads: await store.db.selectFrom('task_workloads').selectAll().where('dag_id', '=', dagId).execute(),
      }));
    }
    await worker.stop();
    const rows = await store.db.selectFrom('task_workloads').select('state').where('dag_id', '=', dagId).execute();
    assert.deepEqual(rows.map((row) => row.state), ['queued']);
    replacement = new TaskWorkerService(options);
    replacement.start();
    await scheduler.stop();
    assert.equal((await store.getDagRun(dagId, 'run')).state, 'success');
  } finally {
    await worker?.stop();
    await replacement?.stop();
    scheduler?.executor.cancelDagRun(dagId, 'run');
    await scheduler?.stop();
    await processor.stop();
    await api.close();
    await store.close();
    await makeWritable(directory);
    await rm(directory, { recursive: true, force: true });
  }
});

test('stopping releases an in-flight claim after a transient error', { timeout: 10_000 }, async () => {
  let claimArrived, unblock, released = false, releaseAttempts = 0;
  const arrived = new Promise((resolve) => { claimArrived = resolve; });
  const gate = new Promise((resolve) => { unblock = resolve; });
  const server = createServer(async (request, response) => {
    if (request.url.endsWith('/claim')) {
      claimArrived();
      await gate;
      response.setHeader('content-type', 'application/json');
      response.end(JSON.stringify({ workload: { workloadId: 'work' }, leaseToken: 'lease', leaseDurationMs: 60_000 }));
    } else if (request.url.endsWith('/release')) {
      assert.equal(request.headers.authorization, 'Bearer lease');
      if (++releaseAttempts === 1) {
        response.writeHead(503).end();
        return;
      }
      released = true;
      response.writeHead(204).end();
    } else response.writeHead(404).end();
  });
  await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
  const worker = new TaskWorkerService({
    apiUrl: `http://127.0.0.1:${server.address().port}`, executionApiToken: 'worker', pollIntervalMs: 60_000,
  });
  try {
    worker.start();
    await arrived;
    const stopped = worker.stop();
    unblock();
    await stopped;
    assert.equal(released, true);
    assert.equal(releaseAttempts, 2);
  } finally {
    unblock();
    await worker.stop();
    await new Promise((resolve) => server.close(resolve));
  }
});

test('stopping wakes an idle worker', { timeout: 5_000 }, async () => {
  let polled;
  const ready = new Promise((resolve) => { polled = resolve; });
  const server = createServer((request, response) => {
    if (request.url.includes('connection-tests/claim')) polled();
    response.writeHead(204).end();
  });
  await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
  const worker = new TaskWorkerService({
    apiUrl: `http://127.0.0.1:${server.address().port}`, executionApiToken: 'worker', pollIntervalMs: 60_000,
  });
  try {
    worker.start();
    await ready;
    await delay(20);
    await worker.stop();
  } finally {
    await worker.stop();
    await new Promise((resolve) => server.close(resolve));
  }
});

test('shutdown grace starts while a claim is in flight', { timeout: 5_000 }, async () => {
  let claimCount = 0, unblock, claimPending, aborted;
  const gate = new Promise((resolve) => { unblock = resolve; });
  const pending = new Promise((resolve) => { claimPending = resolve; });
  const abortSeen = new Promise((resolve) => { aborted = resolve; });
  const server = createServer(async (request, response) => {
    if (request.url.endsWith('/connection-tests/claim')) {
      if (++claimCount === 1) {
        response.setHeader('content-type', 'application/json');
        response.end(JSON.stringify({
          connectionTest: { requestId: 'test', connection: { connectionId: 'test', connType: 'custom' } },
          leaseToken: 'lease', leaseDurationMs: 60_000,
        }));
      } else {
        claimPending();
        await gate;
        response.writeHead(204).end();
      }
    } else response.writeHead(204).end();
  });
  await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
  const worker = new TaskWorkerService({
    apiUrl: `http://127.0.0.1:${server.address().port}`, executionApiToken: 'worker',
    maxConcurrency: 2, shutdownGracePeriodMs: 0,
    connectionTestProviders: [{
      connectionTypes: ['custom'],
      async testConnection(_connection, { signal }) {
        await new Promise((resolve) => signal.addEventListener('abort', resolve, { once: true }));
        aborted();
      },
    }],
  });
  try {
    worker.start();
    await pending;
    const stopping = worker.stop();
    await abortSeen;
    unblock();
    await stopping;
  } finally {
    unblock();
    await worker.stop();
    await new Promise((resolve) => server.close(resolve));
  }
});

test('connection tests drain by default and requeue after a shutdown deadline', { timeout: 15_000 }, async () => {
  const store = createSqliteMetadataStore(':memory:');
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'worker', executionApiToken: 'worker', logger: false });
  let worker, replacement, unblock;
  try {
    const apiUrl = await api.app.listen({ host: '127.0.0.1', port: 0 });
    const options = { apiUrl, executionApiToken: 'worker', maxConcurrency: 1, pollIntervalMs: 25 };
    const hash = 'b'.repeat(64);
    await store.enqueueConnectionTestRequest({ connectionId: 'first', connType: 'custom' }, hash);
    let started;
    const ready = new Promise((resolve) => { started = resolve; });
    const gate = new Promise((resolve) => { unblock = resolve; });
    worker = new TaskWorkerService({ ...options, connectionTestProviders: [{
      connectionTypes: ['custom'], async testConnection() { started(); await gate; return 'done'; },
    }] });
    await worker.runOnce();
    await ready;
    let stopped = false;
    const stopping = worker.stop().then(() => { stopped = true; });
    await delay(20);
    assert.equal(stopped, false);
    unblock();
    await stopping;
    assert.equal((await store.getConnectionTestRequest(hash)).state, 'success');

    const nextHash = 'c'.repeat(64);
    await store.enqueueConnectionTestRequest({ connectionId: 'second', connType: 'custom' }, nextHash);
    let nextStarted;
    const nextReady = new Promise((resolve) => { nextStarted = resolve; });
    worker = new TaskWorkerService({ ...options, shutdownGracePeriodMs: 0, connectionTestProviders: [{
      connectionTypes: ['custom'], async testConnection() { nextStarted(); await new Promise(() => {}); },
    }] });
    await worker.runOnce();
    await nextReady;
    await worker.stop();
    assert.equal((await store.getConnectionTestRequest(nextHash)).state, 'queued');
    replacement = new TaskWorkerService({ ...options, connectionTestProviders: [{
      connectionTypes: ['custom'], testConnection() { return 'recovered'; },
    }] });
    await replacement.runOnce();
    await replacement.stop();
    assert.equal((await store.getConnectionTestRequest(nextHash)).state, 'success');
  } finally {
    unblock?.();
    await worker?.stop();
    await replacement?.stop();
    await api.close();
    await store.close();
  }
});
