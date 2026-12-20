import assert from 'node:assert/strict';
import { chmod, mkdir, mkdtemp, readFile, readdir, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import {
  AirflowApiServer, createSqliteMetadataStore, DagDirectorySource, DagProcessorService,
  ExecutionApiTaskRunner, ProcessTaskRunner, SchedulerService, TaskWorkerService,
} from '../dist/index.js';

async function makeWritable(directory) {
  await chmod(directory, 0o755);
  for (const item of await readdir(directory, { withFileTypes: true })) {
    if (item.isDirectory()) await makeWritable(join(directory, item.name));
  }
}

for (const remote of [false, true]) {
  test(`pinned callbacks and retry policies run in ${remote ? 'remote' : 'local'} workers`, { timeout: 180_000 }, async () => {
    const directory = await mkdtemp(join(tmpdir(), 'airflow-callbacks-'));
    const root = join(directory, 'dags');
    const cache = join(directory, 'cache');
    const log = join(directory, 'callbacks.log');
    const store = createSqliteMetadataStore(join(directory, 'metadata.db'));
    const processor = new DagProcessorService({ dagSource: new DagDirectorySource({ rootDir: root, bundleCacheDir: cache }),
      metadataStore: store });
    const api = new AirflowApiServer({ metadataStore: store, apiToken: 'token', executionApiToken: 'token', logger: false });
    let scheduler, worker;
    try {
      await mkdir(root);
      await writeFile(join(root, 'dag.mjs'), `
        import { appendFile } from 'node:fs/promises';
        import { DAG, task, sensor, skipTask, RetryDecision } from ${JSON.stringify(new URL('../dist/index.js', import.meta.url).href)};
        const record = (event) => async (ctx) => {
          await appendFile(${JSON.stringify(log)}, JSON.stringify([event, ctx.taskId, ctx.tryNumber]) + '\\n');
          ctx.xcom.push('callback_' + event, ctx.tryNumber);
        };
        const retry = task('retry', (ctx) => {
          if (ctx.tryNumber === 1) throw new Error('try again');
          return 'done';
        }, { retries: 1, retryDelayMs: 0, retryPolicy: { evaluate: (error, attempt, max) =>
          error.message === 'try again' && attempt === 1 && max === 2 ? RetryDecision.retry({ delayMs: 0 }) : RetryDecision.fail() },
          onExecuteCallback: record('execute'), onRetryCallback: record('retry'), onSuccessCallback: record('success') });
        const skip = task('skip', () => skipTask('requested'), { onSkippedCallback: record('skipped') });
        const fail = task('fail', () => { throw new Error('expected failure'); }, { onFailureCallback: record('failure') });
        const wait = sensor('wait', (ctx) => {
          if (ctx.tryNumber === 1) throw new RangeError('try sensor again');
          return true;
        }, { mode: 'poke', retries: 1, retryDelayMs: 0, retryPolicy: { evaluate: (error, attempt, max) =>
          error instanceof RangeError && error.message === 'try sensor again' && attempt === 1 && max === 2
            ? RetryDecision.retry({ delayMs: 0 }) : RetryDecision.fail('Unexpected sensor failure') },
          onRetryCallback: record('sensor_retry') });
        export const failed = new DAG({ dagId: 'callback_failed', tasks: [retry, wait, skip, fail], onFailureCallback: record('dag_failure') });
        export const successful = new DAG({ dagId: 'callback_success', tasks: [task('ok', () => 1)], onSuccessCallback: record('dag_success') });
      `);
      await processor.runOnce();
      assert.deepEqual((await store.listDagImportErrors()).items, []);
      for (const id of ['callback_failed', 'callback_success']) {
        const response = await api.app.inject({ method: 'POST', url: `/api/v2/dags/${id}/dagRuns`,
          headers: { authorization: 'Bearer token' }, payload: { dag_run_id: 'run', logical_date: null } });
        assert.equal(response.statusCode, 200, response.body);
      }
      const apiUrl = remote ? await api.app.listen({ host: '127.0.0.1', port: 0 }) : undefined;
      if (remote) {
        worker = new TaskWorkerService({ apiUrl, executionApiToken: 'token', bundleRoot: directory, pollIntervalMs: 25 });
        worker.start();
      }
      scheduler = new SchedulerService({ metadataStore: store, useSerializedDagDefinitions: true, bundleCacheDir: cache,
        taskRunner: remote ? new ExecutionApiTaskRunner({ apiUrl, apiToken: 'token', pollIntervalMs: 25 }) : new ProcessTaskRunner() });
      await scheduler.runOnce();
      await scheduler.stop();
      assert.equal((await store.getDagRun('callback_failed', 'run')).state, 'failed');
      assert.equal((await store.getDagRun('callback_success', 'run')).state, 'success');
      const events = (await readFile(log, 'utf8')).trim().split('\n').map(JSON.parse);
      assert.deepEqual(events.map(([event]) => event).sort(),
        ['dag_failure', 'dag_success', 'execute', 'execute', 'failure', 'retry', 'sensor_retry', 'skipped', 'success'].sort());
      assert.ok(events.some(([event, id, attempt]) => event === 'retry' && id === 'retry' && attempt === 2), JSON.stringify(events));
      assert.ok(events.some(([event, id, attempt]) => event === 'success' && id === 'retry' && attempt === 2), JSON.stringify(events));
      assert.ok(events.some(([event, id, attempt]) => event === 'sensor_retry' && id === 'wait' && attempt === 2), JSON.stringify(events));
      assert.equal((await store.getTaskInstance('callback_failed', 'run', 'wait')).state, 'success');
      assert.equal(await store.getXCom('callback_failed', 'run', 'retry', 'callback_success', -1), 2);
    } finally {
      for (const id of ['callback_failed', 'callback_success']) scheduler?.executor.cancelDagRun(id, 'run');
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
