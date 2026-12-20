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

test('remote task clients read prior runs and write to another task instance', { timeout: 90_000 }, async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airflow-remote-client-'));
  const root = join(directory, 'dags');
  const store = createSqliteMetadataStore(join(directory, 'metadata.db'));
  const processor = new DagProcessorService({
    dagSource: new DagDirectorySource({ rootDir: root, bundleCacheDir: join(directory, 'cache') }), metadataStore: store,
  });
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'token', executionApiToken: 'token', logger: false });
  let scheduler, worker;
  try {
    await mkdir(root);
    await writeFile(join(root, 'dag.mjs'), `
      import { DAG, task, taskGroup } from ${JSON.stringify(new URL('../dist/index.js', import.meta.url).href)};
      const source = task('source', () => 'ready');
      const mapped = task('mapped', (_, args) => args.value).expand({ value: [10, 20] });
      const reader = task('reader', async ({ client, logicalDate }) => {
        const prior = await client.getXCom({ key: 'checkpoint', taskId: 'source', includePriorDates: true });
        const mapped = await client.getXCom({ key: 'return_value', taskId: 'mapped', mapIndex: null });
        await client.setXCom({ key: 'checkpoint', taskId: 'source', value: logicalDate.getUTCDate() });
        const current = await client.getXCom({ key: 'checkpoint', taskId: 'source' });
        return { prior, mapped, current };
      }).dependsOn(source, mapped);
      const loop = taskGroup('loop', () => {
        const write = task('write', async ({ client, loop }) => {
          await client.setXCom({ key: 'marker', value: loop.index });
          return loop.index;
        });
        task('read', async ({ client, loop }) => {
          const value = await client.getXCom({ key: 'marker', taskId: 'loop.write' });
          if (value !== loop.index) throw new Error('The loop XCom belongs to another iteration.');
          await client.setXCom({ key: 'copy', taskId: 'loop.write', value });
          return value;
        }).dependsOn(write);
      }).loop({ maxIterations: 2, until: ({ index }) => index === 2 });
      export const dag = new DAG({ dagId: 'remote_client', tasks: [source, mapped, reader, loop] });
    `);
    await processor.runOnce();
    assert.deepEqual((await store.listDagImportErrors()).items, []);
    const apiUrl = await api.app.listen({ host: '127.0.0.1', port: 0 });
    worker = new TaskWorkerService({ apiUrl, executionApiToken: 'token', bundleRoot: directory, pollIntervalMs: 25 });
    worker.start();
    for (const day of [1, 2]) {
      const created = await api.app.inject({ method: 'POST', url: '/api/v2/dags/remote_client/dagRuns',
        headers: { authorization: 'Bearer token' }, payload: {
          dag_run_id: 'run_' + day, logical_date: `2026-01-0${day}T00:00:00Z`,
        } });
      assert.equal(created.statusCode, 200, created.body);
      scheduler = new SchedulerService({ metadataStore: store, useSerializedDagDefinitions: true,
        bundleCacheDir: join(directory, 'cache'), taskRunner: new ExecutionApiTaskRunner({ apiUrl, apiToken: 'token', pollIntervalMs: 25 }) });
      await scheduler.runOnce();
      await scheduler.stop();
      const reader = await store.getTaskInstance('remote_client', 'run_' + day, 'reader', -1);
      assert.equal(reader.state, 'success', JSON.stringify(reader.error));
      assert.deepEqual(reader.result, { prior: day === 1 ? null : 1, mapped: [10, 20], current: day });
      const iterations = (await store.listTaskInstances('remote_client', 'run_' + day))
        .filter((item) => item.taskId === 'loop.read').sort((a, b) => a.regionIndex - b.regionIndex);
      assert.deepEqual(iterations.map((item) => [item.state, item.result]), [['success', 1], ['success', 2]]);
      for (const iteration of iterations) {
        assert.equal(await store.getXCom('remote_client', 'run_' + day, 'loop.write', 'copy', -1,
          iteration.regionId, iteration.regionIndex), iteration.regionIndex);
      }
    }
  } finally {
    await scheduler?.stop();
    await worker?.stop();
    await processor.stop();
    await api.close();
    await store.close();
    await makeWritable(directory);
    await rm(directory, { recursive: true, force: true });
  }
});
