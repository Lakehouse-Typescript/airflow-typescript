import assert from 'node:assert/strict';
import { access, chmod, mkdtemp, mkdir, readdir, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import {
  AirflowApiServer, bashTask, createSqliteMetadataStore, DAG, DagDirectorySource, DagProcessorService,
  bashSensor, ExecutionApiTaskRunner, LocalExecutor, ProcessTaskRunner, SchedulerService, TaskWorkerService,
} from '../dist/index.js';

test('Bash tasks require a callable output processor', () => {
  assert.throws(() => bashTask('run', { outputProcessor: 42 }), /outputProcessor/);
});

test('Bash tasks report a missing shell when PATH has no executable', { skip: process.platform === 'win32' }, async () => {
  const path = process.env.PATH;
  process.env.PATH = '/nonexistent/airflow-shell';
  try {
    const dag = new DAG({ dagId: 'missing_bash', tasks: [bashTask('work', { bashCommand: 'true' })] });
    const result = await new LocalExecutor().run(dag);
    assert.equal(result.taskInstances[0].state, 'failed');
    assert.match(result.taskInstances[0].error.message, /exit code 127/);
  } finally {
    if (path === undefined) delete process.env.PATH;
    else process.env.PATH = path;
  }
});

test('Bash tasks render inputs, expose context, and apply exit and output policies', async () => {
  const store = createSqliteMetadataStore(':memory:');
  const previous = process.env.AIRFLOW_BASH_TEST_MARKER;
  process.env.AIRFLOW_BASH_TEST_MARKER = 'inherited';
  try {
    const command = 'printf "%s\\n" "$AIRFLOW_CTX_DAG_ID|$AIRFLOW_CTX_TASK_ID|$AIRFLOW_CTX_DAG_RUN_ID|$AIRFLOW_CTX_TRY_NUMBER|$VALUE|${AIRFLOW_BASH_TEST_MARKER-unset}"';
    const dag = new DAG({ dagId: 'bash_dag', params: { value: 'rendered' }, tasks: [
      bashTask('replace', { bashCommand: command, env: { VALUE: '{{ params.value }}' } }),
      bashTask('append', { bashCommand: command, env: { VALUE: 'value' }, appendEnv: true }),
      bashTask('process', { bashCommand: 'printf "first\\nlast\\n"', outputProcessor: (value) => value.toUpperCase() }),
      bashTask('streams', { bashCommand: 'printf "out\\n"; printf "err\\n" >&2' }),
      bashTask('skip', { bashCommand: 'exit 99' }),
      bashTask('failure', { bashCommand: 'exit 99', skipOnExitCode: null }),
      bashTask('custom_skip', { bashCommand: 'exit 42', skipOnExitCode: [41, 42] }),
    ] });
    const result = await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    const byId = Object.fromEntries(result.taskInstances.map((item) => [item.taskId, item]));
    assert.equal(byId.replace.result, 'bash_dag|replace|run|1|rendered|unset');
    assert.equal(byId.append.result, 'bash_dag|append|run|1|value|inherited');
    assert.equal(byId.process.result, 'LAST');
    assert.equal(byId.streams.result, 'err');
    assert.equal(byId.skip.state, 'skipped');
    assert.equal(byId.custom_skip.state, 'skipped');
    assert.equal(byId.failure.state, 'failed');
    assert.match(byId.failure.error.message, /99/);
    assert.deepEqual((await store.getTaskInstance('bash_dag', 'run', 'replace')).renderedFields.env, { VALUE: 'rendered' });
  } finally {
    if (previous === undefined) delete process.env.AIRFLOW_BASH_TEST_MARKER;
    else process.env.AIRFLOW_BASH_TEST_MARKER = previous;
    await store.close();
  }
});

test('Bash task options and mapped commands are validated', async () => {
  assert.throws(() => bashTask('bad', { skipOnExitCode: 256 }), /skipOnExitCode/);
  assert.throws(() => bashTask('bad', { outputEncoding: 'invalid' }), /encoding/);
  assert.throws(() => bashTask('bad', { env: { VALUE: 3 } }), /env/);
  const dag = new DAG({ dagId: 'mapped_bash', tasks: [
    bashTask('mapped').expand({ bashCommand: ['printf one', 'printf two'] }),
  ] });
  const result = await new LocalExecutor().run(dag, { runId: 'run' });
  assert.equal(result.dagRun.state, 'success');
  assert.deepEqual(result.taskInstances.filter((item) => item.mapIndex >= 0)
    .sort((a, b) => a.mapIndex - b.mapIndex).map((item) => item.result), ['one', 'two']);
});

test('Bash sensors handle ready, retry, timeout, and error exit codes', { timeout: 15_000 }, async () => {
  assert.throws(() => bashSensor('bad', { retryExitCode: 256 }), /retryExitCode/);
  const dag = new DAG({ dagId: 'bash_sensor', tasks: [
    bashSensor('ready', { bashCommand: 'exit 0', pokeIntervalMs: 5, timeoutMs: 1_000 }),
    bashSensor('retry_code', { bashCommand: 'exit 7', retryExitCode: 7, pokeIntervalMs: 5, timeoutMs: 40 }),
    bashSensor('retry_default', { bashCommand: 'exit 2', pokeIntervalMs: 5, timeoutMs: 40 }),
    bashSensor('unexpected', { bashCommand: 'exit 8', retryExitCode: 7, pokeIntervalMs: 5, timeoutMs: 1_000 }),
  ] });
  const result = await new LocalExecutor().run(dag, { runId: 'run' });
  const byId = Object.fromEntries(result.taskInstances.map((item) => [item.taskId, item]));
  assert.equal(byId.ready.state, 'success');
  assert.equal(byId.retry_code.error.name, 'SensorTimeoutError');
  assert.equal(byId.retry_default.error.name, 'SensorTimeoutError');
  assert.equal(byId.unexpected.error.name, 'TaskFailedError');
  assert.match(byId.unexpected.error.message, /8/);
});

test('Bash tasks clean temporary directories and stop their process group on cancellation', {
  timeout: 20_000,
}, async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airflow-bash-test-'));
  const executor = new LocalExecutor();
  const started = join(directory, 'started');
  const late = join(directory, 'late');
  try {
    const pwd = await executor.run(new DAG({ dagId: 'bash_pwd', tasks: [
      bashTask('pwd', { bashCommand: 'pwd' }),
    ] }), { runId: 'run' });
    await assert.rejects(access(pwd.taskInstances[0].result));
    const dag = new DAG({ dagId: 'bash_cancel', tasks: [bashTask('wait', {
      bashCommand: 'trap \'\' TERM; printf started > "$STARTED"; (sleep 3; printf late > "$LATE") & wait',
      env: { STARTED: started, LATE: late }, appendEnv: true,
    })] });
    const running = executor.run(dag, { runId: 'run' });
    const reason = new Error('Cancelled');
    let ready = false;
    for (let index = 0; index < 500; index += 1) {
      try { await access(started); ready = true; break; } catch { await delay(10); }
    }
    assert.ok(ready);
    assert.equal(executor.cancelDagRun('bash_cancel', 'run', reason), true);
    await assert.rejects(running, (error) => error === reason);
    await delay(3_200);
    await assert.rejects(access(late));
  } finally {
    executor.cancelDagRun('bash_cancel', 'run');
    await rm(directory, { recursive: true, force: true });
  }
});

async function makeWritable(directory) {
  await chmod(directory, 0o755);
  for (const entry of await readdir(directory, { withFileTypes: true })) {
    if (entry.isDirectory()) await makeWritable(join(directory, entry.name));
  }
}

for (const remote of [false, true]) {
  test(`Bash script templates run in ${remote ? 'remote' : 'process'} workers`, { timeout: 90_000 }, async () => {
    const directory = await mkdtemp(join(tmpdir(), 'airflow-bash-worker-'));
    const root = join(directory, 'dags');
    const store = createSqliteMetadataStore(join(directory, 'metadata.db'));
    const processor = new DagProcessorService({
      dagSource: new DagDirectorySource({ rootDir: root, bundleCacheDir: join(directory, 'cache') }),
      metadataStore: store,
    });
    const api = new AirflowApiServer({ metadataStore: store, apiToken: 'token', executionApiToken: 'token', logger: false });
    let scheduler, worker;
    try {
      await mkdir(root);
      await writeFile(join(root, 'script.sh'), 'printf "%s\\n" "{{ params.greeting }} $VALUE"');
      await writeFile(join(root, 'dag.mjs'), `
        import { DAG, bashSensor, bashTask } from ${JSON.stringify(new URL('../dist/index.js', import.meta.url).href)};
        export const dag = new DAG({ dagId: 'bash_worker', params: { greeting: 'hello', value: 'world' },
          tasks: [
            bashTask('work', { bashCommand: 'script.sh', env: { VALUE: '{{ params.value }}' },
              outputProcessor: (value) => value.toUpperCase() }),
            bashSensor('sensor', { bashCommand: 'test "$VALUE" = "world"', env: { VALUE: '{{ params.value }}' },
              pokeIntervalMs: 5, timeoutMs: 1000 }),
          ] });
      `);
      await processor.runOnce();
      assert.deepEqual((await store.listDagImportErrors()).items, []);
      const created = await api.app.inject({
        method: 'POST', url: '/api/v2/dags/bash_worker/dagRuns',
        headers: { authorization: 'Bearer token' }, payload: { dag_run_id: 'run', logical_date: null },
      });
      assert.equal(created.statusCode, 200, created.body);
      const apiUrl = remote ? await api.app.listen({ host: '127.0.0.1', port: 0 }) : undefined;
      if (remote) {
        worker = new TaskWorkerService({ apiUrl, executionApiToken: 'token', bundleRoot: directory, pollIntervalMs: 25 });
        worker.start();
      }
      scheduler = new SchedulerService({
        metadataStore: store, useSerializedDagDefinitions: true, bundleCacheDir: join(directory, 'cache'),
        taskRunner: remote ? new ExecutionApiTaskRunner({ apiUrl, apiToken: 'token', pollIntervalMs: 25 }) : new ProcessTaskRunner(),
      });
      await scheduler.runOnce();
      await scheduler.stop();
      const instance = await store.getTaskInstance('bash_worker', 'run', 'work');
      assert.equal(instance.state, 'success', JSON.stringify(instance.error));
      assert.equal(instance.result, 'HELLO WORLD');
      assert.deepEqual(instance.renderedFields.env, { VALUE: 'world' });
      assert.match(instance.renderedFields.bashCommand, /hello/);
      assert.equal((await store.getTaskInstance('bash_worker', 'run', 'sensor')).state, 'success');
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
