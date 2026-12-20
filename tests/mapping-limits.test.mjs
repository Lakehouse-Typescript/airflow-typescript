import assert from 'node:assert/strict';
import { chmod, mkdir, mkdtemp, readdir, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import {
  AirflowApiServer, createSqliteMetadataStore, DAG, DagDirectorySource, DagProcessorService,
  ExecutionApiTaskRunner, LocalExecutor, PokeReturnValue, ProcessTaskRunner, SchedulerService,
  mappedTaskGroup, sensor, task, TaskWorkerService,
} from '../dist/index.js';
import { getAirflowRuntimeConfig, getMaxMapLength, getMaxMappedInstances } from '../dist/config.js';

async function withLimits(sourceLimit, instanceLimit, run) {
  const source = process.env.AIRFLOW__CORE__MAX_MAP_LENGTH;
  const instances = process.env.AIRFLOW_TS_MAX_MAPPED_INSTANCES;
  try {
    process.env.AIRFLOW__CORE__MAX_MAP_LENGTH = String(sourceLimit);
    process.env.AIRFLOW_TS_MAX_MAPPED_INSTANCES = String(instanceLimit);
    await run();
  } finally {
    if (source === undefined) delete process.env.AIRFLOW__CORE__MAX_MAP_LENGTH;
    else process.env.AIRFLOW__CORE__MAX_MAP_LENGTH = source;
    if (instances === undefined) delete process.env.AIRFLOW_TS_MAX_MAPPED_INSTANCES;
    else process.env.AIRFLOW_TS_MAX_MAPPED_INSTANCES = instances;
  }
}

test('mapping source limits fail the producer and allow retries', async () => {
  await withLimits(2, 10, async () => {
    let calls = 0;
    const retry = task('retry', () => ++calls === 1 ? [1, 2, 3] : [1, 2], { retries: 1, retryDelayMs: 0 });
    const large = task('large', () => ({ a: 1, b: 2, c: 3 }));
    const unrelated = task('unrelated', () => [1, 2, 3]);
    const mapped = task('mapped', (_, args) => args.value).expand({ value: retry.output.map((n) => n * 2) });
    const group = mappedTaskGroup('group', { value: large.output }, ({ value }) =>
      task('work', (_, args) => args.value).partial({ value }));
    const result = await new LocalExecutor().run(new DAG({ dagId: 'source_limits', tasks: [retry, large, unrelated, mapped, group] }));
    const instance = (id) => result.taskInstances.find((item) => item.taskId === id);
    assert.equal(calls, 2);
    assert.equal(instance('retry').state, 'success');
    assert.equal(instance('large').state, 'failed');
    assert.equal(instance('large').error.name, 'UnmappableXComLengthPushedError');
    assert.match(instance('large').error.message, /3.*max_map_length 2/);
    assert.equal(instance('unrelated').state, 'success');
    assert.deepEqual(result.taskInstances.filter((item) => item.taskId === 'mapped').map((item) => item.result), [2, 4]);
    assert.notEqual(instance('group.work').state, 'success');
  });
});

test('sensor results follow the source limit', async () => {
  await withLimits(1, 10, async () => {
    const source = sensor('source', () => new PokeReturnValue(true, ['a', 'b']));
    const mapped = task('mapped', () => 1).expand({ value: source.output });
    const result = await new LocalExecutor().run(new DAG({ dagId: 'sensor_limit', tasks: [source, mapped] }));
    const instance = result.taskInstances.find((item) => item.taskId === 'source');
    assert.equal(instance.state, 'failed');
    assert.equal(instance.error.name, 'UnmappableXComLengthPushedError');
  });
});

test('missing and scalar mapping sources fail before expansion', async () => {
  await withLimits(0, 10, async () => {
    const missing = task('missing', () => undefined);
    const scalar = task('scalar', () => 'abc');
    const empty = task('empty', () => []);
    const mapped = [missing, scalar, empty].map((source) =>
      task('map_' + source.taskId, () => 1).expand({ value: source.output }));
    const result = await new LocalExecutor().run(new DAG({ dagId: 'invalid_sources', tasks: [missing, scalar, empty, ...mapped] }));
    const instance = (id) => result.taskInstances.find((item) => item.taskId === id);
    assert.equal(instance('missing').error.name, 'XComForMappingNotPushedError');
    assert.equal(instance('scalar').error.name, 'UnmappableXComTypePushedError');
    assert.equal(instance('map_missing').state, 'upstream_failed');
    assert.equal(instance('map_scalar').state, 'upstream_failed');
    assert.equal(instance('empty').state, 'success');
    assert.equal(instance('map_empty').state, 'skipped');
  });
});

test('the instance limit covers literals, expressions and Cartesian products', async () => {
  await withLimits(1, 4, async () => {
    assert.throws(() => task('too_many', () => 1).expand({ value: [1, 2, 3, 4, 5] }), /maximum length of 4/);
    assert.throws(() => task('too_many_kwargs', () => 1).expandKwargs(Array.from({ length: 5 }, () => ({}))), /maximum length of 4/);
    const literal = task('literal', (_, args) => args.value).expand({ value: [1, 2, 3] });
    const product = task('product', () => 1).expand({ a: [1, 2], b: [1, 2, 3] });
    const source = task('source', () => [1]);
    const expression = task('expression', () => 1).expand({ value: source.output.concat([2, 3, 4, 5]) });
    const result = await new LocalExecutor().run(new DAG({ dagId: 'instance_limits', tasks: [literal, product, source, expression] }));
    assert.deepEqual(result.taskInstances.filter((item) => item.taskId === 'literal').map((item) => item.result), [1, 2, 3]);
    for (const id of ['product', 'expression']) {
      const instance = result.taskInstances.find((item) => item.taskId === id);
      assert.equal(instance.state, 'failed');
      assert.match(instance.error.message, /maximum.*4/);
    }
  });
});

test('mapped producer results are collected without applying the source limit per result', async () => {
  await withLimits(1, 10, async () => {
    const source = task('source', (_, { value }) => [value, value]).expand({ value: [1, 2] });
    const mapped = task('mapped', (_, { value }) => value).expand({ value: source.output });
    const result = await new LocalExecutor().run(new DAG({ dagId: 'mapped_source_limit', tasks: [source, mapped] }));
    assert.equal(result.dagRun.state, 'success');
    assert.deepEqual(result.taskInstances.filter((item) => item.taskId === 'mapped').map((item) => item.result), [[1, 1], [2, 2]]);
  });
});

test('mapping limits validate configuration and expose the source limit', async () => {
  await withLimits(0, 4, async () => {
    assert.equal(getMaxMapLength(), 0);
    assert.equal(getMaxMappedInstances(), 4);
    const core = getAirflowRuntimeConfig('localhost', 8080).find((section) => section.name === 'core');
    assert.equal(core.options.find((option) => option.key === 'max_map_length').value, '0');
    process.env.AIRFLOW__CORE__MAX_MAP_LENGTH = '-1';
    assert.throws(getMaxMapLength, /MAX_MAP_LENGTH/);
    for (const value of ['0', '1.5', '9007199254740992']) {
      process.env.AIRFLOW_TS_MAX_MAPPED_INSTANCES = value;
      assert.throws(getMaxMappedInstances, /MAX_MAPPED_INSTANCES/);
    }
  });
});

async function makeWritable(directory) {
  await chmod(directory, 0o755);
  for (const entry of await readdir(directory, { withFileTypes: true })) {
    if (entry.isDirectory()) await makeWritable(join(directory, entry.name));
  }
}

for (const remote of [false, true]) test(`mapping source limits in pinned ${remote ? 'remote' : 'local'} workers`,
  { timeout: 90_000 }, async () => withLimits(2, 10, async () => {
    const directory = await mkdtemp(join(tmpdir(), 'airflow-source-limit-'));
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
      await writeFile(join(root, 'dag.mjs'), `
        import { DAG, task } from ${JSON.stringify(new URL('../dist/index.js', import.meta.url).href)};
        const source = task('source', () => [1, 2, 3]);
        const mapped = task('mapped', (_, args) => args.value).expand({ value: source.output });
        export const dag = new DAG({ dagId: 'pinned_limit', tasks: [source, mapped] });
      `);
      await processor.runOnce();
      const created = await api.app.inject({
        method: 'POST', url: '/api/v2/dags/pinned_limit/dagRuns',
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
      const instances = await store.listTaskInstances('pinned_limit', 'run');
      assert.equal((await store.getDagRun('pinned_limit', 'run')).state, 'failed');
      const source = instances.find((item) => item.taskId === 'source');
      assert.equal(source.state, 'failed');
      assert.equal(source.error.name, 'UnmappableXComLengthPushedError');
      assert.equal(instances.find((item) => item.taskId === 'mapped').state, 'upstream_failed');
    } finally {
      await scheduler?.stop();
      await worker?.stop();
      await processor.stop();
      await api.close();
      await store.close();
      await makeWritable(directory);
      await rm(directory, { recursive: true, force: true });
    }
  }));
