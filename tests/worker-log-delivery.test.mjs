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

test('a remote task fails when its logs cannot be stored', { timeout: 120_000 }, async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airflow-worker-logs-'));
  const root = join(directory, 'dags');
  const cache = join(directory, 'cache');
  const store = createSqliteMetadataStore(join(directory, 'metadata.db'));
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'api', executionApiToken: 'worker', logger: false });
  const processor = new DagProcessorService({
    dagSource: new DagDirectorySource({ rootDir: root, bundleCacheDir: cache }), metadataStore: store,
  });
  const originalFetch = globalThis.fetch;
  let logRequests = 0, scheduler, worker;
  globalThis.fetch = async (input, options) => {
    if (new URL(input).pathname.endsWith('/logs')) {
      logRequests++;
      return new Response('Log storage unavailable', { status: 400 });
    }
    return await originalFetch(input, options);
  };
  try {
    await mkdir(root);
    await writeFile(join(root, 'dag.mjs'), `
      import { DAG, task } from ${JSON.stringify(new URL('../dist/index.js', import.meta.url).href)};
      export const dag = new DAG({ dagId: 'log_delivery', isPausedUponCreation: false,
        tasks: [task('work', () => { console.log('Task output'); return 'done'; })] });
    `);
    await processor.runOnce();
    const created = await api.app.inject({ method: 'POST', url: '/api/v2/dags/log_delivery/dagRuns',
      headers: { authorization: 'Bearer api' }, payload: { dag_run_id: 'run', logical_date: null } });
    assert.equal(created.statusCode, 200, created.body);
    const apiUrl = await api.app.listen({ host: '127.0.0.1', port: 0 });
    worker = new TaskWorkerService({ apiUrl, executionApiToken: 'worker', bundleRoot: directory, pollIntervalMs: 25 });
    worker.start();
    scheduler = new SchedulerService({ metadataStore: store, useSerializedDagDefinitions: true, bundleCacheDir: cache,
      taskRunner: new ExecutionApiTaskRunner({ apiUrl, apiToken: 'api', pollIntervalMs: 25 }) });
    await scheduler.runOnce();
    await scheduler.stop();
    const [instance] = await store.listTaskInstances('log_delivery', 'run');
    assert.ok(logRequests > 0);
    assert.equal(instance.state, 'failed');
    assert.match(instance.error.message, /Log storage unavailable/);
    assert.equal((await store.getDagRun('log_delivery', 'run')).state, 'failed');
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
