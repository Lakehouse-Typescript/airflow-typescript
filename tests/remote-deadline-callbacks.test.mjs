import assert from 'node:assert/strict';
import { chmod, mkdir, mkdtemp, readFile, readdir, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import {
  AirflowApiServer, createSqliteMetadataStore, DagDirectorySource, DagProcessorService, DAG,
  ExecutionApiTaskRunner, ProcessTaskRunner, TaskWorkerService, task,
} from '../dist/index.js';

async function makeWritable(directory) {
  await chmod(directory, 0o755);
  for (const entry of await readdir(directory, { withFileTypes: true })) {
    if (entry.isDirectory()) await makeWritable(join(directory, entry.name));
  }
}

test('remote deadline callbacks execute from the pinned bundle and report failures', { timeout: 120_000 }, async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airflow-remote-deadlines-'));
  const root = join(directory, 'dags');
  const output = join(directory, 'callbacks.log');
  const store = createSqliteMetadataStore(join(directory, 'metadata.db'));
  const source = new DagDirectorySource({ rootDir: root, bundleCacheDir: join(directory, 'cache') });
  const processor = new DagProcessorService({ dagSource: source, metadataStore: store });
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'token', executionApiToken: 'token', logger: false });
  let worker;
  const definition = (version) => `
    import { appendFile } from 'node:fs/promises';
    import { AsyncCallback, DAG, DeadlineAlert, DeadlineReference, SyncCallback, task }
      from ${JSON.stringify(new URL('../dist/index.js', import.meta.url).href)};
    const record = async ({ context }) => appendFile(${JSON.stringify(output)},
      JSON.stringify([${JSON.stringify(version)}, context.deadline.name]) + '\\n');
    const reference = DeadlineReference.FIXED_DATETIME(new Date(0));
    export const dag = new DAG({ dagId: 'remote_deadlines', tasks: [task('work', () => 1)], deadline: [
      new DeadlineAlert({ name: 'sync', reference, intervalMs: 0, callback: new SyncCallback(record) }),
      new DeadlineAlert({ name: 'async', reference, intervalMs: 0, callback: new AsyncCallback(record) }),
      new DeadlineAlert({ name: 'fail', reference, intervalMs: 0, callback: new SyncCallback(() => { throw new Error('callback failed'); }) }),
    ] });`;
  try {
    await mkdir(root);
    await writeFile(join(root, 'dag.mjs'), definition('first'));
    await processor.runOnce();
    const dag = (await source.load()).dags[0].dag;
    const response = await api.app.inject({ method: 'POST', url: '/api/v2/dags/remote_deadlines/dagRuns',
      headers: { authorization: 'Bearer token' }, payload: { dag_run_id: 'run', logical_date: null } });
    assert.equal(response.statusCode, 200, response.body);
    const run = await store.getDagRun('remote_deadlines', 'run');
    const context = (name) => ({ dag_run: run, deadline: { name, deadline_time: new Date(0) } });
    await writeFile(join(root, 'dag.mjs'), definition('second'));
    await processor.runOnce();
    const url = await api.app.listen({ host: '127.0.0.1', port: 0 });
    worker = new TaskWorkerService({ apiUrl: url, executionApiToken: 'token', bundleRoot: directory, pollIntervalMs: 25 });
    worker.start();
    const runner = new ExecutionApiTaskRunner({ apiUrl: url, apiToken: 'token', pollIntervalMs: 25 });
    await runner.runDeadlineCallback(dag, 'sync', context('sync'));
    await runner.runAsyncDeadlineCallback(dag, 'async', context('async'));
    await assert.rejects(runner.runDeadlineCallback(dag, 'fail', context('fail')), /callback failed/);
    await assert.rejects(runner.runDeadlineCallback(dag, 'async', context('async')), /not found/);
    await assert.rejects(runner.runDeadlineCallback(dag, 'sync', { ...context('sync'),
      dag_run: { ...run, dagId: 'other' } }), /same|belong/);
    const unpinned = new DAG({ dagId: run.dagId, tasks: [task('work', () => 1)], deadline: dag.deadline });
    await assert.rejects(runner.runDeadlineCallback(unpinned, 'sync', context('sync')), /DagDirectorySource/);
    await assert.rejects(new ProcessTaskRunner().runDeadlineCallback(unpinned, 'sync', context('sync')), /DagDirectorySource/);
    const records = (await readFile(output, 'utf8')).trim().split('\n').map(JSON.parse);
    assert.deepEqual(records, [['first', 'sync'], ['first', 'async']]);
  } finally {
    await worker?.stop();
    await processor.stop();
    await api.close();
    await store.close();
    await makeWritable(directory);
    await rm(directory, { recursive: true, force: true });
  }
});
