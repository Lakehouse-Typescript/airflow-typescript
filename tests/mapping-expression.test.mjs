import assert from 'node:assert/strict';
import { chmod, mkdir, mkdtemp, readdir, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import {
  AirflowApiServer, createSqliteMetadataStore, DAG, DagDirectorySource, DagProcessorService,
  ExecutionApiTaskRunner, LocalExecutor, ProcessTaskRunner, SchedulerService, skipTask, task, TaskWorkerService,
} from '../dist/index.js';
import { deserializeDAGDefinition } from '../dist/dag-serialization.js';

async function makeWritable(directory) {
  await chmod(directory, 0o755);
  for (const entry of await readdir(directory, { withFileTypes: true })) {
    if (entry.isDirectory()) await makeWritable(join(directory, entry.name));
  }
}

test('mapping expressions combine outputs and defer transforms until task execution', async () => {
  const calls = [];
  const first = task('first', () => [1, 2, 3]);
  const second = task('second', () => ['a', 'b']);
  const zipped = task('zipped', (_, { value }) => value).expand({
    value: first.output.zip(second.output).map(([n, s]) => {
      calls.push(n);
      return s + n;
    }),
  });
  const longest = task('longest', (_, { value }) => value)
    .expand({ value: first.output.zipLongest(null, second.output) });
  const joined = task('joined', (_, { value }) => value)
    .expand({ value: first.output.concat(second.output, [9]).map(String) });
  const kwargs = task('kwargs', (_, args) => args).partial({ fixed: true })
    .expandKwargs(first.output.map((n) => ({ value: n * 10 })));
  const filtered = task('filtered', (_, { value }) => value).expand({
    value: first.output.map((n) => n === 2 ? skipTask('omit') : n * 2),
  });
  const dag = new DAG({ dagId: 'expressions', tasks: [first, second, zipped, longest, joined, kwargs, filtered] });
  assert.deepEqual(calls, []);
  const definition = JSON.parse(JSON.stringify(dag.toDefinition()));
  const restored = deserializeDAGDefinition(definition).toDefinition();
  assert.deepEqual(JSON.parse(JSON.stringify(restored.tasks)), definition.tasks);
  assert.deepEqual(zipped.upstreamTasks.map((item) => item.taskId).sort(), ['first', 'second']);
  const result = await new LocalExecutor().run(dag);
  assert.equal(result.dagRun.state, 'success');
  const values = (id) => result.taskInstances.filter((item) => item.taskId === id).map((item) => item.result);
  assert.deepEqual(values('zipped'), ['a1', 'b2']);
  assert.deepEqual(values('longest'), [[1, 'a'], [2, 'b'], [3, null]]);
  assert.deepEqual(values('joined'), ['1', '2', '3', 'a', 'b', '9']);
  assert.deepEqual(values('kwargs'), [10, 20, 30].map((value) => ({ fixed: true, value })));
  assert.deepEqual(result.taskInstances.filter((item) => item.taskId === 'filtered').map((item) => item.state),
    ['success', 'skipped', 'success']);
  assert.deepEqual(calls, [1, 2]);
});

test('mapping expression validation handles empty and invalid sources', async () => {
  const source = task('source', () => []);
  assert.throws(() => source.output.map(null), /function/);
  assert.throws(() => source.output.concat(5), /mapping source/);
  assert.throws(() => source.expand({ value: source.output.map(String) }), /own output/);
  const empty = task('empty', () => 1).expand({ value: source.output.zip([1]) });
  const result = await new LocalExecutor().run(new DAG({ dagId: 'empty', tasks: [source, empty] }));
  assert.equal(result.taskInstances.find((item) => item.taskId === 'empty').state, 'skipped');
  const invalid = task('invalid', () => 5);
  const mapped = task('mapped', () => 1).expand({ value: invalid.output.map(String) });
  const failed = await new LocalExecutor().run(new DAG({ dagId: 'invalid', tasks: [invalid, mapped] }));
  assert.equal(failed.dagRun.state, 'failed');
  assert.match(failed.taskInstances.find((item) => item.taskId === 'invalid').error.message, /array or object/);
  assert.equal(failed.taskInstances.find((item) => item.taskId === 'mapped').state, 'upstream_failed');
});

test('nested transforms preserve source order and validate mapped keyword arguments', async () => {
  const source = task('source', () => [1, 2]);
  const combined = source.output.map((n) => n + 1)
    .zip(source.output.map((n) => n * 3))
    .map(([a, b]) => a + b)
    .concat([10]).map(async (n) => n * 2);
  const mapped = task('mapped', (_, { value }) => value).expand({ value: combined });
  const invalid = task('invalid', () => 0).partial({ value: 1 })
    .expandKwargs(source.output.map((n) => ({ value: n })));
  const result = await new LocalExecutor().run(new DAG({ dagId: 'nested', tasks: [source, mapped, invalid] }));
  assert.deepEqual(result.taskInstances.filter((item) => item.taskId === 'mapped').map((item) => item.result), [10, 18, 20]);
  assert.match(result.taskInstances.find((item) => item.taskId === 'invalid').error.message, /both partial and mapped/);
});

for (const remote of [false, true]) test(`mapping transforms run in pinned ${remote ? 'remote' : 'local'} workers`,
  { timeout: 90_000 }, async () => {
    const directory = await mkdtemp(join(tmpdir(), 'airflow-expression-worker-'));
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
        import { DAG, task, skipTask } from ${JSON.stringify(new URL('../dist/index.js', import.meta.url).href)};
        const source = task('source', () => [1, 2, 3]);
        const other = task('other', () => ['a', 'b']);
        const mapped = task('mapped', (_, { value }) => value, { mapIndexTemplate: '{{ task.parameters.value }}' })
          .expand({ value: source.output.zip(other.output).map(([n, s]) => s + n) });
        const filtered = task('filtered', (_, { value }) => value)
          .expand({ value: source.output.map((n) => n === 2 ? skipTask('omit') : [n, process.pid]) });
        const kwargs = task('kwargs', (_, args) => args).partial({ fixed: true })
          .expandKwargs(other.output.map((name) => ({ name })));
        export const dag = new DAG({ dagId: 'pinned_expression', tasks: [source, other, mapped, filtered, kwargs] });
      `);
      await processor.runOnce();
      const created = await api.app.inject({
        method: 'POST', url: '/api/v2/dags/pinned_expression/dagRuns',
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
      const instances = await store.listTaskInstances('pinned_expression', 'run');
      assert.equal((await store.getDagRun('pinned_expression', 'run')).state, 'success',
        JSON.stringify(instances.map(({ taskId, state, error }) => ({ taskId, state, error }))));
      assert.deepEqual(instances.filter((item) => item.taskId === 'mapped').map((item) => item.result), ['a1', 'b2']);
      assert.deepEqual(instances.filter((item) => item.taskId === 'mapped').map((item) => item.renderedMapIndex), ['a1', 'b2']);
      const filtered = instances.filter((item) => item.taskId === 'filtered');
      assert.deepEqual(filtered.map((item) => item.state), ['success', 'skipped', 'success']);
      assert.notEqual(filtered[0].result[1], process.pid);
      assert.deepEqual(instances.filter((item) => item.taskId === 'kwargs').map((item) => item.result),
        [{ fixed: true, name: 'a' }, { fixed: true, name: 'b' }]);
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
