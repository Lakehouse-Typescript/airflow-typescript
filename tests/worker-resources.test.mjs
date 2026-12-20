import assert from 'node:assert/strict';
import { chmod, mkdir, mkdtemp, readdir, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import {
  AirflowApiServer, asset, createSqliteMetadataStore, DagDirectorySource, DagProcessorService,
  ExecutionApiTaskRunner, ProcessTaskRunner, SchedulerService, TaskWorkerService,
} from '../dist/index.js';

async function makeWritable(directory) {
  await chmod(directory, 0o755);
  for (const entry of await readdir(directory, { withFileTypes: true })) {
    if (entry.isDirectory()) await makeWritable(join(directory, entry.name));
  }
}

for (const remote of [false, true]) {
  test(`task resources round-trip through a ${remote ? 'remote' : 'process'} worker`, { timeout: 90_000 }, async () => {
    const directory = await mkdtemp(join(tmpdir(), 'airflow-worker-resources-'));
    const root = join(directory, 'dags');
    const store = createSqliteMetadataStore(join(directory, 'metadata.db'));
    const api = new AirflowApiServer({ metadataStore: store, apiToken: 'token', executionApiToken: 'token', logger: false });
    const processor = new DagProcessorService({
      dagSource: new DagDirectorySource({ rootDir: root, bundleCacheDir: join(directory, 'cache') }), metadataStore: store,
    });
    let scheduler, worker;
    try {
      await mkdir(root);
      await store.setVariable('region', 'eu');
      await store.createConnection({ connectionId: 'warehouse', connType: 'postgres', host: 'db.example' });
      await store.registerAssets([asset('test://orders', { name: 'orders' }).toDefinition()]);
      await writeFile(join(root, 'dag.mjs'), `
        import assert from 'node:assert/strict';
        import { DAG, NEVER_EXPIRE, task } from ${JSON.stringify(new URL('../dist/index.js', import.meta.url).href)};
        const target = task('target', () => 'done');
        export const targetDag = new DAG({ dagId: 'resource_target', isPausedUponCreation: false, tasks: [target] });
        const work = task('work', async ({ client }) => {
          assert.equal(await client.getVariableOrThrow('region'), 'eu');
          await client.setVariable('temporary', 'value', 'temporary value');
          assert.equal(await client.getVariable('temporary'), 'value');
          await client.deleteVariable('temporary');
          assert.equal(await client.getVariable('temporary'), null);
          assert.equal((await client.getConnectionOrThrow('warehouse')).host, 'db.example');
          assert.equal(await client.getConnection('missing'), null);
          await client.taskStateStore.set('cursor', { offset: 2 }, { retention: NEVER_EXPIRE });
          assert.equal(await client.taskStateStore.has('cursor'), true);
          assert.deepEqual(await client.taskStateStore.get('cursor'), { offset: 2 });
          await client.taskStateStore.set('temporary', true, { retention: 60 });
          await client.taskStateStore.delete('temporary');
          await client.taskStateStore.clear();
          assert.equal(await client.taskStateStore.has('cursor'), false);
          await client.assetStateStore.set({ name: 'orders' }, 'offset', 3);
          assert.equal(await client.assetStateStore.has('test://orders', 'offset'), true);
          assert.equal(await client.assetStateStore.get({ uri: 'test://orders' }, 'offset'), 3);
          await client.assetStateStore.delete({ name: 'orders' }, 'offset');
          assert.equal(await client.assetStateStore.get('test://orders', 'offset', -1), -1);
          await client.assetStateStore.set('test://orders', 'offset', 4);
          await client.assetStateStore.clear({ name: 'orders' });
          await client.setXCom({ key: 'checkpoint', value: { offset: 5 } });
          assert.deepEqual(await client.getXCom({ key: 'checkpoint' }), { offset: 5 });
          const request = { dagId: 'resource_target', runId: 'child', logicalDate: '2026-01-01T00:00:00Z',
            runAfter: '2026-01-01T00:00:00Z', conf: { source: 'parent' },
            resetDagRun: false, failWhenDagIsPaused: true };
          assert.equal((await client.triggerDagRun(request)).status, 'created');
          assert.equal((await client.triggerDagRun(request)).status, 'exists');
          assert.ok(await client.getDagRunState({ dagId: 'resource_target', runId: 'child' }));
          const snapshot = await client.getExternalTaskStates({
            dagId: 'resource_target', logicalDates: ['2026-01-01T00:00:00Z'], taskIds: ['target'],
          });
          assert.equal(snapshot.dagExists, true);
          assert.equal(snapshot.runs.length, 1);
          return 'complete';
        });
        export const parentDag = new DAG({ dagId: 'resource_parent', tasks: [work] });
      `);
      await processor.runOnce();
      assert.deepEqual((await store.listDagImportErrors()).items, []);
      const response = await api.app.inject({ method: 'POST', url: '/api/v2/dags/resource_parent/dagRuns',
        headers: { authorization: 'Bearer token' }, payload: { dag_run_id: 'parent', logical_date: null } });
      assert.equal(response.statusCode, 200, response.body);
      const apiUrl = remote ? await api.app.listen({ host: '127.0.0.1', port: 0 }) : undefined;
      if (remote) {
        worker = new TaskWorkerService({ apiUrl, executionApiToken: 'token', bundleRoot: directory, pollIntervalMs: 25 });
        worker.start();
      }
      scheduler = new SchedulerService({ metadataStore: store, useSerializedDagDefinitions: true,
        bundleCacheDir: join(directory, 'cache'),
        taskRunner: remote ? new ExecutionApiTaskRunner({ apiUrl, apiToken: 'token', pollIntervalMs: 25 }) : new ProcessTaskRunner() });
      await scheduler.runOnce();
      await scheduler.stop();
      const instances = await store.listTaskInstances('resource_parent', 'parent');
      assert.equal(instances[0].state, 'success', JSON.stringify(instances));
      assert.equal(instances[0].result, 'complete');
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
}
