import assert from 'node:assert/strict';
import { chmod, mkdir, mkdtemp, readdir, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import {
  AirflowApiServer, createSqliteMetadataStore, DagDirectorySource, DagProcessorService,
  ExecutionApiTaskRunner, SchedulerService, TaskWorkerService,
} from '../dist/index.js';

async function makeWritable(directory) {
  await chmod(directory, 0o755);
  for (const entry of await readdir(directory, { withFileTypes: true })) {
    if (entry.isDirectory()) await makeWritable(join(directory, entry.name));
  }
}

test('remote workers exchange chunked inputs, results and XCom values', { timeout: 180_000 }, async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airflow-worker-chunks-'));
  const root = join(directory, 'dags');
  const store = createSqliteMetadataStore(join(directory, 'metadata.db'));
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'api', executionApiToken: 'worker', logger: false });
  const processor = new DagProcessorService({
    dagSource: new DagDirectorySource({ rootDir: root, bundleCacheDir: join(directory, 'cache') }), metadataStore: store,
  });
  const originalFetch = globalThis.fetch;
  const workerErrors = [];
  let chunkUploads = 0;
  globalThis.fetch = async (input, options) => {
    if (new URL(input).pathname.endsWith('/payload-chunks') && options?.method === 'POST' && ++chunkUploads === 1) {
      return new Response(null, { status: 503 });
    }
    return await originalFetch(input, options);
  };
  let scheduler, worker;
  try {
    await mkdir(root);
    await writeFile(join(root, 'dag.mjs'), `
      import { DAG, task } from ${JSON.stringify(new URL('../dist/index.js', import.meta.url).href)};
      const target = task('target', () => 'ready');
      const produce = task('produce', async ({ xcom, client }) => {
        const value = 'x'.repeat(12 * 1024 * 1024);
        await xcom.pushAsync('large', value);
        await client.setXCom({ key: 'client_large', taskId: 'target', value });
        return [value];
      }).dependsOn(target);
      const consume = task('consume', async ({ xcom, client }, { value }) => {
        const pushed = await xcom.pullAsync('produce', 'large');
        if (pushed !== value) throw new Error('XCom did not match the mapped input.');
        const written = await client.getXCom({ key: 'client_large', taskId: 'target', mapIndex: -1 });
        if (written !== value) throw new Error('Cross-task XCom did not match the mapped input.');
        return value.length;
      }).expand({ value: produce.output });
      export const dag = new DAG({ dagId: 'large_payload', isPausedUponCreation: false, tasks: [produce, consume, target] });
    `);
    await processor.runOnce();
    assert.deepEqual((await store.listDagImportErrors()).items, []);
    const created = await api.app.inject({ method: 'POST', url: '/api/v2/dags/large_payload/dagRuns',
      headers: { authorization: 'Bearer api' }, payload: { dag_run_id: 'run', logical_date: null } });
    assert.equal(created.statusCode, 200, created.body);
    const apiUrl = await api.app.listen({ host: '127.0.0.1', port: 0 });
    worker = new TaskWorkerService({ apiUrl, executionApiToken: 'worker', bundleRoot: directory, pollIntervalMs: 25,
      onError: (error) => { workerErrors.push(error); throw new Error('Reporting unavailable'); } });
    worker.start();
    scheduler = new SchedulerService({ metadataStore: store, useSerializedDagDefinitions: true,
      bundleCacheDir: join(directory, 'cache'), taskRunner: new ExecutionApiTaskRunner({ apiUrl, apiToken: 'api', pollIntervalMs: 25 }) });
    await scheduler.runOnce();
    await scheduler.stop();
    const instances = await store.listTaskInstances('large_payload', 'run');
    assert.equal((await store.getDagRun('large_payload', 'run')).state, 'success',
      JSON.stringify(instances.map(({ taskId, state, error }) => ({ taskId, state, error }))));
    assert.equal(instances.find((item) => item.taskId === 'consume').result, 12 * 1024 * 1024);
    assert.equal(instances.find((item) => item.taskId === 'target').result, 'ready');
    assert.equal((await store.getXCom('large_payload', 'run', 'target', 'client_large', -1)).length, 12 * 1024 * 1024);
    const workloads = await store.db.selectFrom('task_workloads')
      .select(['task_id', 'payload_upload_id', 'result_upload_id']).where('dag_id', '=', 'large_payload').execute();
    assert.ok(workloads.find((item) => item.task_id === 'produce').result_upload_id);
    assert.ok(workloads.find((item) => item.task_id === 'consume').payload_upload_id);
    assert.ok(chunkUploads >= 2);
    assert.equal(workerErrors.length, 1);
  } finally {
    await scheduler?.stop();
    await worker?.stop();
    await processor.stop();
    await api.close();
    await store.close();
    globalThis.fetch = originalFetch;
    await makeWritable(directory);
    await rm(directory, { recursive: true, force: true });
  }
});
