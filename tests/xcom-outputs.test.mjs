import assert from 'node:assert/strict';
import { chmod, mkdir, mkdtemp, readdir, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import {
  AirflowApiServer, branch, createPostgresMetadataStore, createSqliteMetadataStore, DAG, DagDirectorySource,
  DagProcessorService, ExecutionApiTaskRunner, LocalExecutor, PokeReturnValue, ProcessTaskRunner,
  SchedulerService, sensor, task, TaskWorkerService,
} from '../dist/index.js';
import { deserializeDAGDefinition } from '../dist/dag-serialization.js';

for (const dialect of ['sqlite', 'postgres']) test(`${dialect} publishes configured XCom outputs`, {
  skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL,
}, async () => {
  const store = dialect === 'sqlite' ? createSqliteMetadataStore(':memory:')
    : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
  const dagId = 'outputs_' + dialect + '_' + crypto.randomUUID();
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'token', logger: false });
  try {
    const single = task('single', () => ({ items: [1, 2] }));
    const multi = task('multi', ({ xcom }) => {
      xcom.push('items', ['old']);
      return { items: [3, 4], count: 2, return_value: 'nested' };
    }, { multipleOutputs: true }).partial({ shared: true });
    const silent = task('silent', ({ xcom }) => {
      xcom.push('note', 'manual');
      return { hidden: true };
    }, { doXcomPush: false, multipleOutputs: true });
    const check = task('check', ({ xcom }) => ({
      single: xcom.pull('single'), singleItem: xcom.pull('single', 'items'),
      full: xcom.pull('multi'), items: xcom.pull('multi', 'items'), count: xcom.pull('multi', 'count'),
      silent: xcom.pull('silent'), note: xcom.pull('silent', 'note'), hidden: xcom.pull('silent', 'hidden'),
    })).dependsOn(single, multi, silent);
    const mapped = task('mapped', (_, args) => args.item).expand({ item: multi.outputFor('items') });
    const route = branch('route', () => 'left', { doXcomPush: false });
    const left = task('left', () => 'left').dependsOn(route);
    const right = task('right', () => 'right').dependsOn(route);
    const sensed = sensor('sensed', () => new PokeReturnValue(true, { count: 7 }), { multipleOutputs: true });
    const dag = new DAG({ dagId, tasks: [single, multi, silent, check, mapped, route, left, right, sensed] });
    const definition = JSON.parse(JSON.stringify(dag.toDefinition()));
    const restored = deserializeDAGDefinition(definition).toDefinition();
    assert.deepEqual(restored.tasks.map(({ doXcomPush, multipleOutputs }) => [doXcomPush, multipleOutputs]),
      definition.tasks.map(({ doXcomPush, multipleOutputs }) => [doXcomPush, multipleOutputs]));
    const result = await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    assert.equal(result.dagRun.state, 'success');
    const values = result.taskInstances.find((item) => item.taskId === 'check').result;
    assert.deepEqual(values, {
      single: { items: [1, 2] }, full: { items: [3, 4], count: 2, return_value: 'nested' },
      items: [3, 4], count: 2, note: 'manual',
    });
    assert.deepEqual(result.taskInstances.filter((item) => item.taskId === 'mapped').map((item) => item.result), [3, 4]);
    assert.equal(result.taskInstances.find((item) => item.taskId === 'left').state, 'success');
    assert.equal(result.taskInstances.find((item) => item.taskId === 'right').state, 'skipped');
    const records = await store.listXComRecords(dagId, 'run');
    assert.equal(records.find((item) => item.taskId === 'sensed' && item.key === 'count').value, 7);
    assert.deepEqual(records.filter((item) => item.taskId === 'silent').map((item) => item.key), ['note']);
    const response = await api.app.inject({ method: 'GET', url: `/api/v2/dags/${dagId}/tasks/multi`,
      headers: { authorization: 'Bearer token' } });
    assert.equal(response.json().multiple_outputs, true);
    assert.equal(response.json().do_xcom_push, true);
  } finally {
    try { await store.deleteDagDefinition(dagId); } finally { await api.close(); await store.close(); }
  }
});

test('multiple outputs validate before publishing and honor task defaults', async () => {
  assert.throws(() => task('bad', () => 1, { multipleOutputs: 'yes' }), /multipleOutputs/);
  assert.throws(() => task('bad', () => 1, { doXcomPush: 1 }), /doXcomPush/);
  const invalid = task('invalid', ({ xcom }) => { xcom.push('manual', 1); return [1, 2]; });
  const emptyKey = task('empty_key', () => ({ '': 1 }));
  const disabled = task('disabled', () => 1, { doXcomPush: false });
  const mapped = task('mapped', () => 1, { multipleOutputs: false }).expand({ value: disabled.output });
  const dag = new DAG({ dagId: 'invalid_outputs', defaultArgs: { multipleOutputs: true },
    tasks: [invalid, emptyKey, disabled, mapped] });
  const result = await new LocalExecutor().run(dag);
  assert.equal(result.taskInstances.find((item) => item.taskId === 'invalid').state, 'failed');
  assert.match(result.taskInstances.find((item) => item.taskId === 'empty_key').error.message, /keys/);
  assert.equal(result.taskInstances.find((item) => item.taskId === 'disabled').error.name, 'XComForMappingNotPushedError');
  assert.equal(result.taskInstances.find((item) => item.taskId === 'mapped').state, 'upstream_failed');
});

async function makeWritable(directory) {
  await chmod(directory, 0o755);
  for (const entry of await readdir(directory, { withFileTypes: true })) {
    if (entry.isDirectory()) await makeWritable(join(directory, entry.name));
  }
}

for (const remote of [false, true]) test(`configured outputs in pinned ${remote ? 'remote' : 'local'} workers`,
  { timeout: 90_000 }, async () => {
    const directory = await mkdtemp(join(tmpdir(), 'airflow-outputs-'));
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
        import { DAG, task } from ${JSON.stringify(new URL('../dist/index.js', import.meta.url).href)};
        const source = task('source', () => ({ items: [1, 2], count: 2 }), { multipleOutputs: true });
        const mapped = task('mapped', (_, args) => args.value).expand({ value: source.outputFor('items') });
        const silent = task('silent', async ({ xcom }) => { await xcom.pushAsync('note', 'ok'); return 'hidden'; },
          { doXcomPush: false });
        const check = task('check', ({ xcom }) => [xcom.pull('source', 'count'), xcom.pull('silent', 'note'),
          xcom.pull('silent') ?? 'empty']).dependsOn(source, silent);
        export const dag = new DAG({ dagId: 'pinned_outputs', tasks: [source, mapped, silent, check] });
      `);
      await processor.runOnce();
      const created = await api.app.inject({ method: 'POST', url: '/api/v2/dags/pinned_outputs/dagRuns',
        headers: { authorization: 'Bearer token' }, payload: { dag_run_id: 'run', logical_date: null } });
      assert.equal(created.statusCode, 200, created.body);
      const apiUrl = remote ? await api.app.listen({ host: '127.0.0.1', port: 0 }) : undefined;
      if (remote) {
        worker = new TaskWorkerService({ apiUrl, executionApiToken: 'token', bundleRoot: directory, pollIntervalMs: 25 });
        worker.start();
      }
      scheduler = new SchedulerService({ metadataStore: store, useSerializedDagDefinitions: true,
        bundleCacheDir: join(directory, 'cache'),
        taskRunner: remote ? new ExecutionApiTaskRunner({ apiUrl, apiToken: 'token', pollIntervalMs: 25 }) : new ProcessTaskRunner(),
      });
      await scheduler.runOnce();
      await scheduler.stop();
      assert.equal((await store.getDagRun('pinned_outputs', 'run')).state, 'success');
      const instances = await store.listTaskInstances('pinned_outputs', 'run');
      assert.deepEqual(instances.find((item) => item.taskId === 'check').result, [2, 'ok', 'empty']);
      assert.deepEqual(instances.filter((item) => item.taskId === 'mapped').map((item) => item.result), [1, 2]);
      assert.deepEqual((await store.listXComRecords('pinned_outputs', 'run'))
        .filter((item) => item.taskId === 'silent').map((item) => item.key), ['note']);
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
