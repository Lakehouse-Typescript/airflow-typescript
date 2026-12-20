import assert from 'node:assert/strict';
import { chmod, mkdir, mkdtemp, readFile, readdir, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import test from 'node:test';
import { createSqliteMetadataStore, DagDirectorySource, DagProcessorService, ProcessTaskRunner, SchedulerService }
  from '../dist/index.js';
import { createManualDagRun } from '../dist/manual-dag-run-service.js';

async function makeWritable(directory) {
  await chmod(directory, 0o755);
  for (const entry of await readdir(directory, { withFileTypes: true })) {
    if (entry.isDirectory()) await makeWritable(join(directory, entry.name));
  }
}

test('embedded async deadlines execute the run’s pinned bundle after a refresh', { timeout: 120_000 }, async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airflow-pinned-async-'));
  const root = join(directory, 'dags');
  const cache = join(directory, 'cache');
  const output = join(directory, 'callback.log');
  const store = createSqliteMetadataStore(':memory:');
  const processor = new DagProcessorService({ metadataStore: store,
    dagSource: new DagDirectorySource({ rootDir: root, bundleName: 'deadlines', bundleCacheDir: cache }) });
  const runner = new ProcessTaskRunner();
  const runCallback = runner.runAsyncDeadlineCallback.bind(runner);
  const calls = [], errors = [];
  runner.runAsyncDeadlineCallback = async (...args) => {
    calls.push([args[1], args[2].dag_run.runId, args[3] instanceof AbortSignal]);
    return await runCallback(...args);
  };
  const scheduler = new SchedulerService({ metadataStore: store, useSerializedDagDefinitions: true,
    bundleCacheDir: cache, embeddedTriggerer: true, taskRunner: runner, onError: (error) => errors.push(error) });
  const source = (version) => `
    import { appendFile } from 'node:fs/promises';
    import { AsyncCallback, DAG, DeadlineAlert, DeadlineReference, task }
      from ${JSON.stringify(new URL('../dist/index.js', import.meta.url).href)};
    const callback = async ({ context }) => appendFile(${JSON.stringify(output)},
      JSON.stringify([${JSON.stringify(version)}, context.dag_run.runId, context.deadline.name]) + '\\n');
    export const dag = new DAG({ dagId: 'pinned_async', isPausedUponCreation: false,
      tasks: [task('work', () => 1)], deadline: [new DeadlineAlert({ name: 'async',
        reference: DeadlineReference.FIXED_DATETIME(new Date(0)), intervalMs: 0,
        callback: new AsyncCallback(callback) })] });`;
  try {
    await mkdir(root);
    await writeFile(join(root, 'dag.mjs'), source('first'));
    await processor.runOnce();
    assert.deepEqual((await store.listDagImportErrors()).items, []);
    await createManualDagRun(store, { dagId: 'pinned_async', runId: 'run', logicalDate: null, triggeredBy: 'cli' });
    await writeFile(join(root, 'dag.mjs'), source('second'));
    await processor.runOnce();
    assert.deepEqual((await store.listDagImportErrors()).items, []);
    await scheduler.runOnce();
    const deadline = Date.now() + 30_000;
    let state;
    do {
      state = (await store.db.selectFrom('dag_run_deadlines').select('state')
        .where('dag_id', '=', 'pinned_async').where('run_id', '=', 'run').executeTakeFirst())?.state;
      if (state !== 'delivered') await delay(20);
    } while (state !== 'delivered' && Date.now() < deadline);
    assert.equal(state, 'delivered', errors.map((error) => error.message).join('; '));
    assert.deepEqual(calls, [['async', 'run', true]]);
    assert.deepEqual(JSON.parse((await readFile(output, 'utf8')).trim()), ['first', 'run', 'async']);
    assert.deepEqual(errors, []);
  } finally {
    await scheduler.stop();
    await processor.stop();
    await store.close();
    await makeWritable(directory);
    await rm(directory, { recursive: true, force: true });
  }
});
