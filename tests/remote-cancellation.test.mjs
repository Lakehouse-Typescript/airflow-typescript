import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { chmod, mkdir, mkdtemp, readdir, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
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
  test(`${dialect} cancels unsubmitted, running and expired workloads safely`, {
    skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL,
  }, async () => {
    const directory = await mkdtemp(join(tmpdir(), 'airflow-cancel-'));
    const store = dialect === 'sqlite' ? createSqliteMetadataStore(join(directory, 'metadata.db'))
      : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
    const dagId = 'cancel_' + randomUUID();
    const queue = 'queue_' + randomUUID();
    const api = new AirflowApiServer({ metadataStore: store, apiToken: 'scheduler', logger: false });
    const cancel = (id, body, token = 'scheduler') => api.app.inject({
      method: 'POST', url: `/api/v2/execution/workloads/${id}/cancel`,
      headers: { authorization: 'Bearer ' + token }, ...(body === undefined ? {} : { payload: body }),
    });
    try {
      const dag = new DAG({ dagId, tasks: [task('work', () => 1)] });
      await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
      const input = {
        workloadId: randomUUID(), dagId, runId: 'run', taskId: 'work', mapIndex: -1, tryNumber: 1,
        queue, bundleName: 'bundle', bundleVersion: 'a'.repeat(64), payload: 'payload',
      };
      assert.equal((await cancel(input.workloadId, input, 'wrong')).statusCode, 401);
      assert.equal((await cancel(input.workloadId, { ...input, workloadId: 'different' })).statusCode, 400);
      assert.deepEqual((await cancel(input.workloadId, input)).json(), { state: 'cancelled' });
      assert.equal((await store.enqueueTaskWorkload(input)).state, 'cancelled');
      assert.equal((await cancel(input.workloadId, { ...input, payload: 'different' })).statusCode, 400);

      const running = { ...input, workloadId: randomUUID() };
      await store.enqueueTaskWorkload(running);
      const now = new Date();
      const claim = await store.claimNextTaskWorkload('worker', queue, now, new Date(now.getTime() + 60_000));
      assert.equal(claim.workloadId, running.workloadId);
      assert.deepEqual((await cancel(running.workloadId, running)).json(), { state: 'cancelling' });
      assert.deepEqual((await cancel(running.workloadId)).json(), { state: 'cancelling' });
      assert.equal(await store.finishTaskWorkload(running.workloadId, 'worker', 'cancelled', ''), true);
      assert.deepEqual((await cancel(running.workloadId)).json(), { state: 'cancelled' });

      const expired = { ...input, workloadId: randomUUID() };
      await store.enqueueTaskWorkload(expired);
      await store.claimNextTaskWorkload('worker', queue, now, new Date(now.getTime() + 60_000));
      await store.db.updateTable('task_workloads').set({ lease_expires_at: '2000-01-01T00:00:00.000Z' })
        .where('workload_id', '=', expired.workloadId).execute();
      assert.deepEqual((await cancel(expired.workloadId)).json(), { state: 'cancelled' });
      assert.equal(await store.finishTaskWorkload(expired.workloadId, 'worker', 'succeeded', 'late'), false);
    } finally {
      await api.close();
      try { await store.deleteDagDefinition(dagId); } finally {
        await store.close();
        await rm(directory, { recursive: true, force: true });
      }
    }
  });
}

test('a timed-out remote task stops before its retry starts', { timeout: 180_000 }, async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airflow-remote-timeout-'));
  const root = join(directory, 'dags');
  const cache = join(directory, 'cache');
  const marker = join(directory, 'stopped');
  const dagId = 'timeout_' + randomUUID();
  const store = createSqliteMetadataStore(join(directory, 'metadata.db'));
  const processor = new DagProcessorService({
    dagSource: new DagDirectorySource({ rootDir: root, bundleCacheDir: cache }), metadataStore: store,
  });
  const api = new AirflowApiServer({
    metadataStore: store, apiToken: 'token', executionApiToken: 'token',
    taskWorkloadLeaseDurationMs: 15_000, logger: false,
  });
  let scheduler, worker, timeout;
  try {
    await mkdir(root);
    await writeFile(join(root, 'dag.mjs'), `
      import { DAG, task } from ${JSON.stringify(new URL('../dist/index.js', import.meta.url).href)};
      import { readFile, writeFile } from 'node:fs/promises';
      const work = task('work', async ({ signal, tryNumber }) => {
        if (tryNumber === 1) {
          await new Promise((resolve) => signal.addEventListener('abort', resolve, { once: true }));
          await writeFile(${JSON.stringify(marker)}, 'stopped');
          return 'interrupted';
        }
        return await readFile(${JSON.stringify(marker)}, 'utf8');
      }, { retries: 1, retryDelayMs: 0, executionTimeoutMs: 30_000 });
      export const dag = new DAG({ dagId: ${JSON.stringify(dagId)}, tasks: [work] });
    `);
    await processor.runOnce();
    const response = await api.app.inject({
      method: 'POST', url: `/api/v2/dags/${dagId}/dagRuns`,
      headers: { authorization: 'Bearer token' }, payload: { dag_run_id: 'run', logical_date: null },
    });
    assert.equal(response.statusCode, 200, response.body);
    const apiUrl = await api.app.listen({ host: '127.0.0.1', port: 0 });
    worker = new TaskWorkerService({
      apiUrl, executionApiToken: 'token', bundleRoot: root, pollIntervalMs: 25, shutdownGracePeriodMs: 0,
    });
    worker.start();
    scheduler = new SchedulerService({
      metadataStore: store, useSerializedDagDefinitions: true, bundleCacheDir: cache,
      taskRunner: new ExecutionApiTaskRunner({ apiUrl, apiToken: 'token', pollIntervalMs: 25 }),
    });
    await scheduler.runOnce();
    await Promise.race([
      scheduler.stop(),
      new Promise((_, reject) => { timeout = setTimeout(() => reject(new Error('Run did not finish.')), 150_000); }),
    ]);
    const [instance] = await store.listTaskInstances(dagId, 'run');
    assert.equal((await store.getDagRun(dagId, 'run')).state, 'success', JSON.stringify(instance.error));
    assert.equal(instance.tryNumber, 2);
    assert.equal(instance.result, 'stopped');
    const workloads = await store.db.selectFrom('task_workloads').select(['try_number', 'state'])
      .where('dag_id', '=', dagId).orderBy('try_number').execute();
    assert.deepEqual(workloads, [{ try_number: 1, state: 'cancelled' }, { try_number: 2, state: 'succeeded' }]);
  } finally {
    clearTimeout(timeout);
    scheduler?.executor.cancelDagRun(dagId, 'run');
    await worker?.stop();
    await scheduler?.stop();
    await processor.stop();
    await api.close();
    await store.close();
    await makeWritable(directory);
    await rm(directory, { recursive: true, force: true });
  }
});
