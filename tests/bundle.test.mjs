import assert from 'node:assert/strict';
import { chmod, mkdir, mkdtemp, readdir, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import {
  AirflowApiServer,
  createSqliteMetadataStore,
  DagDirectorySource,
  DagProcessorService,
  ExecutionApiTaskRunner,
  LocalExecutor,
  ProcessTaskRunner,
  SchedulerService,
  TaskWorkerService,
} from '../dist/index.js';

async function makeDirectoriesWritable(directory) {
  await chmod(directory, 0o755);
  for (const entry of await readdir(directory, { withFileTypes: true })) {
    if (entry.isDirectory()) await makeDirectoriesWritable(join(directory, entry.name));
  }
}

test('a pinned sensor resumes a deferral in a new worker process', { timeout: 90_000 }, async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airflow-deferred-bundle-'));
  const root = join(directory, 'dags');
  const cache = join(directory, 'cache');
  const store = createSqliteMetadataStore(join(directory, 'metadata.db'));
  const entry = new URL('../dist/index.js', import.meta.url).href;
  let scheduler;
  try {
    await mkdir(root);
    await writeFile(join(root, 'dag.mjs'), `
      import { DAG, sensor, timeTrigger } from ${JSON.stringify(entry)};
      const wait = sensor('wait', ({ triggerEvent, xcom, defer, tryNumber }) => {
        if (triggerEvent === undefined) {
          xcom.push('checkpoint', 'saved');
          defer(timeTrigger(new Date(0)));
        }
        return xcom.pull('wait', 'checkpoint') === 'saved' && tryNumber === 1;
      }, { mode: 'reschedule', timeoutMs: 60_000 });
      export const dag = new DAG({ dagId: 'pinned_sensor', tasks: [wait] });
    `);
    const snapshot = await new DagDirectorySource({ rootDir: root, bundleCacheDir: cache }).load();
    assert.equal(snapshot.dags.length, 1);
    const dag = snapshot.dags[0].dag;
    const runner = new ProcessTaskRunner();
    await new LocalExecutor({ metadataStore: store, taskRunner: runner }).run(dag, { runId: 'run' });
    assert.equal((await store.getTaskInstance('pinned_sensor', 'run', 'wait')).state, 'deferred');
    scheduler = new SchedulerService({ dags: [dag], metadataStore: store, taskRunner: runner });
    await scheduler.triggerer.runOnce();
    await scheduler.stop();
    scheduler = new SchedulerService({ dags: [dag], metadataStore: store, taskRunner: new ProcessTaskRunner() });
    for (let attempt = 0; attempt < 600; attempt++) {
      await scheduler.runOnce();
      const instance = await store.getTaskInstance('pinned_sensor', 'run', 'wait');
      if (instance.state === 'success' || instance.state === 'failed') break;
      await new Promise((resolve) => setTimeout(resolve, 50));
    }
    const instance = await store.getTaskInstance('pinned_sensor', 'run', 'wait');
    assert.equal(instance.state, 'success', JSON.stringify(instance.error));
    assert.equal(instance.tryNumber, 1);
  } finally {
    await scheduler?.stop();
    await store.close();
    await makeDirectoriesWritable(directory);
    await rm(directory, { recursive: true, force: true });
  }
});

for (const remote of [false, true]) test(`a serialized scheduler executes pinned bundles with ${remote ? 'remote' : 'local'} workers`, async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airflow-bundle-'));
  const root = join(directory, 'dags');
  const cache = join(directory, 'cache');
  const workerRoot = join(directory, 'worker');
  const store = createSqliteMetadataStore(join(directory, 'metadata.db'));
  const entry = new URL('../dist/index.js', import.meta.url).href;
  const sourceText = (version) => `
    import { DAG, task, taskGroup } from ${JSON.stringify(entry)};
    const extract = task('extract', ({ xcom }) => { xcom.push('source', ${JSON.stringify(version)}); return 21; });
    const consume = task('consume', ({ xcom }) => ({
      value: xcom.pull('extract') * 2, source: xcom.pull('extract', 'source'),
    })).dependsOn(extract);
    const loop = taskGroup('loop', () => {
      return task('advance', ({ loop, xcom }) => {
        xcom.push('source', ${JSON.stringify(version)});
        return (typeof loop.previous === 'number' ? loop.previous : 0) + 1;
      });
    }).loop({ maxIterations: 3, until: ({ result }) => result >= 2 });
    const report = task('report', ({ xcom }) => ({
      values: xcom.pull('loop.advance'), sources: xcom.pull('loop.advance', 'source'),
    })).dependsOn(loop);
    const values = task('values', () => [1, 2]);
    const mapLoop = taskGroup('map_loop', () =>
      task('double', (_, { value }) => value * 2).expand({ value: values.output }),
    ).loop({ maxIterations: 1 });
    const mappedReport = task('mapped_report', ({ xcom }) => xcom.pull('map_loop.double')).dependsOn(mapLoop);
    export const dag = new DAG({ dagId: 'pinned', tasks: [extract, consume, loop, report, values, mapLoop, mappedReport] });
  `;
  const processor = new DagProcessorService({
    dagSource: new DagDirectorySource({ rootDir: root, bundleCacheDir: cache }),
    metadataStore: store,
  });
  const api = new AirflowApiServer({
    metadataStore: store, apiToken: 'local-test-token', executionApiToken: 'local-test-token', logger: false,
  });
  let scheduler;
  let worker;
  try {
    await mkdir(root);
    await writeFile(join(root, 'dag.mjs'), sourceText('v1'));
    await processor.runOnce();
    const response = await api.app.inject({
      method: 'POST',
      url: '/api/v2/dags/pinned/dagRuns',
      headers: { authorization: 'Bearer local-test-token' },
      payload: { dag_run_id: 'old', logical_date: null },
    });
    assert.equal(response.statusCode, 200, response.body);
    await writeFile(join(root, 'dag.mjs'), sourceText('v2'));
    await processor.runOnce();
    const apiUrl = remote ? await api.app.listen({ host: '127.0.0.1', port: 0 }) : undefined;
    if (remote) {
      await mkdir(workerRoot);
      worker = new TaskWorkerService({
        apiUrl, executionApiToken: 'local-test-token', bundleRoot: workerRoot, pollIntervalMs: 25,
      });
      worker.start();
    }
    scheduler = new SchedulerService({
      metadataStore: store,
      useSerializedDagDefinitions: true,
      bundleCacheDir: cache,
      taskRunner: remote
        ? new ExecutionApiTaskRunner({ apiUrl, apiToken: 'local-test-token', pollIntervalMs: 25 })
        : new ProcessTaskRunner(),
    });
    await scheduler.runOnce();
    let timeout;
    try {
      await Promise.race([
        scheduler.stop(),
        new Promise((_, reject) => {
          timeout = setTimeout(() => {
            scheduler.executor.cancelDagRun('pinned', 'old');
            reject(new Error('Worker did not finish within 120 seconds.'));
          }, 120_000);
        }),
      ]);
    } finally {
      clearTimeout(timeout);
    }
    const tasks = await store.listTaskInstances('pinned', 'old');
    assert.equal((await store.getDagRun('pinned', 'old'))?.state, 'success',
      JSON.stringify(tasks.map(({ taskId, mapIndex, state, error }) => ({ taskId, mapIndex, state, error }))));
    assert.deepEqual(tasks.find((instance) => instance.taskId === 'consume')?.result, { value: 42, source: 'v1' });
    assert.deepEqual(tasks.find((instance) => instance.taskId === 'report')?.result, {
      values: [1, 2], sources: ['v1', 'v1'],
    });
    assert.deepEqual(tasks.find((instance) => instance.taskId === 'mapped_report')?.result, [[2, 4]]);
  } finally {
    await scheduler?.stop();
    await worker?.stop();
    await processor.stop();
    await api.close();
    await store.close();
    await makeDirectoriesWritable(directory);
    await rm(directory, { recursive: true, force: true });
  }
});

test('a local task worker aborts when its scheduler process exits', { timeout: 90_000 }, async () => {
  const { spawn } = await import('node:child_process');
  const { readFile, stat } = await import('node:fs/promises');
  const { setTimeout: delay } = await import('node:timers/promises');
  const directory = await mkdtemp(join(tmpdir(), 'airflow-worker-disconnect-'));
  const root = join(directory, 'dags');
  const cache = join(directory, 'cache');
  const marker = join(directory, 'started');
  const filename = join(directory, 'metadata.db');
  const entry = new URL('../dist/index.js', import.meta.url).href;
  const store = createSqliteMetadataStore(filename);
  const processor = new DagProcessorService({
    dagSource: new DagDirectorySource({ rootDir: root, bundleCacheDir: cache }),
    metadataStore: store,
  });
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'test', logger: false });
  let child;
  let workerPid;
  try {
    await mkdir(root);
    await writeFile(join(root, 'dag.mjs'), `
      import { writeFileSync } from 'node:fs';
      import { DAG, task } from ${JSON.stringify(entry)};
      const work = task('work', async ({ signal }) => {
        writeFileSync(process.env.WORK_MARKER, String(process.pid));
        signal.addEventListener('abort', () => writeFileSync(process.env.WORK_MARKER + '_aborted', 'yes'));
        setInterval(() => {}, 60_000);
        await new Promise(() => {});
      });
      export const dag = new DAG({ dagId: 'disconnect', tasks: [work] });
    `);
    await processor.runOnce();
    const created = await api.app.inject({
      method: 'POST', url: '/api/v2/dags/disconnect/dagRuns',
      headers: { authorization: 'Bearer test' },
      payload: { dag_run_id: 'run', logical_date: null },
    });
    assert.equal(created.statusCode, 200, created.body);
    const source = `
      import { createSqliteMetadataStore, ProcessTaskRunner, SchedulerService } from ${JSON.stringify(entry)};
      const scheduler = new SchedulerService({
        metadataStore: createSqliteMetadataStore(process.env.DB_FILE),
        useSerializedDagDefinitions: true, bundleCacheDir: process.env.BUNDLE_CACHE,
        taskRunner: new ProcessTaskRunner(),
      });
      await scheduler.runOnce();
      setInterval(() => {}, 60_000);
    `;
    const schedulerFile = join(directory, 'scheduler.mjs');
    await writeFile(schedulerFile, source);
    child = spawn(process.execPath, [schedulerFile], {
      env: { ...process.env, DB_FILE: filename, BUNDLE_CACHE: cache, WORK_MARKER: marker },
      stdio: ['ignore', 'ignore', 'pipe'],
    });
    let stderr = '';
    child.stderr.on('data', (chunk) => { stderr += chunk; });
    const waitForFile = async (path) => {
      for (let i = 0; i < 600; i++) {
        if (await stat(path).then(() => true, () => false)) return;
        if (child.exitCode !== null && path === marker) throw new Error('Scheduler exited before starting the task: ' + stderr);
        await delay(50);
      }
      throw new Error('Timed out waiting for ' + path);
    };
    await waitForFile(marker);
    workerPid = Number(await readFile(marker, 'utf8'));
    const exited = new Promise((resolve) => child.once('exit', resolve));
    child.kill('SIGKILL');
    await exited;
    await waitForFile(marker + '_aborted');
  } finally {
    if (child && child.exitCode === null && child.signalCode === null) child.kill('SIGKILL');
    if (workerPid) {
      try { process.kill(workerPid, 'SIGKILL'); } catch {}
    }
    await processor.stop();
    await api.close();
    await store.close();
    await makeDirectoriesWritable(directory);
    await rm(directory, { recursive: true, force: true });
  }
});
