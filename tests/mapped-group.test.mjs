import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { chmod, mkdir, mkdtemp, readdir, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import {
  AirflowApiServer, createPostgresMetadataStore, createSqliteMetadataStore, DAG, DagDirectorySource, DagProcessorService,
  branch, ExecutionApiTaskRunner, LocalExecutor, mappedTaskGroup, mappedTaskGroupKwargs, ProcessTaskRunner,
  SchedulerService, task, taskGroup, TaskWorkerService,
} from '../dist/index.js';
import { deserializeDAGDefinition } from '../dist/dag-serialization.js';

async function makeWritable(directory) {
  await chmod(directory, 0o755);
  for (const entry of await readdir(directory, { withFileTypes: true })) {
    if (entry.isDirectory()) await makeWritable(join(directory, entry.name));
  }
}

test('mapped groups run depth-first and scope XCom reads to the matching index', { timeout: 10_000 }, async () => {
  let release;
  const released = new Promise((resolve) => { release = resolve; });
  const events = [];
  const source = task('source', () => ['a', 'b']);
  const group = mappedTaskGroup('files', { file: source.output }, ({ file }) => {
    const first = task('first', async ({ mapIndex }, args) => {
      if (mapIndex === 1) {
        await Promise.race([released, new Promise((_, reject) =>
          setTimeout(() => reject(new Error('Depth-first execution stalled.')), 2000))]);
      }
      events.push('first-' + mapIndex);
      return args.file.toUpperCase();
    }).partial({ file });
    return task('second', ({ mapIndex, xcom }, args) => {
      events.push('second-' + mapIndex);
      if (mapIndex === 0) release();
      return [args.file, xcom.pull('files.first')];
    }).partial({ file }).dependsOn(first);
  });
  const report = task('report', ({ xcom }) => xcom.pull('files.second')).dependsOn(group);
  const dag = new DAG({ dagId: 'mapped_group', tasks: [source, group, report] });
  const definition = JSON.parse(JSON.stringify(dag.toDefinition()));
  const restored = deserializeDAGDefinition(definition).toDefinition();
  assert.deepEqual(JSON.parse(JSON.stringify(restored.taskGroups)), definition.taskGroups);
  const result = await new LocalExecutor().run(dag);
  assert.equal(result.dagRun.state, 'success');
  assert.deepEqual(result.taskInstances.find((item) => item.taskId === 'report').result, [['a', 'A'], ['b', 'B']]);
  assert.ok(events.indexOf('second-0') < events.indexOf('first-1'));
});

test('mapped groups handle empty inputs and reject nested mapping and loops', async () => {
  const empty = mappedTaskGroup('empty', { value: [] }, ({ value }) => task('work', (_, args) => args.value).partial({ value }));
  const result = await new LocalExecutor().run(new DAG({ dagId: 'empty_group', tasks: [empty] }));
  assert.equal(result.taskInstances[0].state, 'skipped');
  assert.throws(() => mappedTaskGroup('outer', { x: [1] }, () =>
    mappedTaskGroup('inner', { x: [1] }, () => task('work', () => 1))), /cannot contain/);
  assert.throws(() => mappedTaskGroup('outer', { x: [1] }, () =>
    task('work', () => 1).expand({ x: [1] })), /cannot contain mapped tasks/);
  assert.throws(() => mappedTaskGroup('outer', { x: [1] }, () =>
    taskGroup('inner', () => task('work', () => 1)).loop({ maxIterations: 1 })), /cannot contain/);
  let leaked;
  mappedTaskGroup('owner', { value: [1] }, ({ value }) => { leaked = value; });
  const outside = task('outside', () => 1).partial({ value: leaked });
  assert.throws(() => new DAG({ dagId: 'invalid_ref', tasks: [outside] }), /does not belong/);
});

test('mapped group branches select independently for each index', async () => {
  const group = mappedTaskGroup('route', { side: ['left', 'right'] }, ({ side }) => {
    const choose = branch('choose', (_, args) => 'route.' + args.side).partial({ side });
    const left = task('left', () => 'left').dependsOn(choose);
    const right = task('right', () => 'right').dependsOn(choose);
    return task('join', ({ xcom }) => xcom.pull('route.left') ?? xcom.pull('route.right'),
      { triggerRule: 'none_failed_min_one_success' }).dependsOn(left, right);
  });
  const report = task('report', ({ xcom }) => xcom.pull('route.join')).dependsOn(group);
  const result = await new LocalExecutor().run(new DAG({ dagId: 'branch_group', tasks: [group, report] }));
  assert.equal(result.dagRun.state, 'success');
  assert.deepEqual(result.taskInstances.find((item) => item.taskId === 'report').result, ['left', 'right']);
  assert.deepEqual(result.taskInstances.filter((item) => item.taskId === 'route.left').map((item) => item.state),
    ['success', 'skipped']);
});

for (const dialect of ['sqlite', 'postgres']) test(`${dialect} mapped group clearing follows changed upstream lengths`, {
  skip: dialect === 'postgres' && !process.env.AIRFLOW_TEST_POSTGRES_URL, timeout: 90_000,
}, async () => {
  const store = dialect === 'sqlite' ? createSqliteMetadataStore(':memory:')
    : createPostgresMetadataStore(process.env.AIRFLOW_TEST_POSTGRES_URL);
  const dagId = 'clear_group_' + randomUUID();
  const batches = [[{ name: 'a' }, { name: 'b' }], [{ name: 'c' }], [], [{ name: 'd' }, { name: 'e' }]];
  const source = task('source', () => batches.shift());
  const group = mappedTaskGroupKwargs('files', ['name'], source.output.map((item) => item), ({ name }) =>
    task('work', (_, args) => args.name).partial({ name }));
  const report = task('report', ({ xcom }) => xcom.pull('files.work') ?? [], { triggerRule: 'all_done' }).dependsOn(group);
  const dag = new DAG({ dagId, tasks: [source, group, report] });
  const api = new AirflowApiServer({ metadataStore: store, apiToken: 'token', logger: false });
  try {
    await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    const mapped = await api.app.inject({
      method: 'GET', url: `/api/v2/dags/${dagId}/dagRuns/run/taskInstances/files.work/listMapped`,
      headers: { authorization: 'Bearer token' },
    });
    assert.equal(mapped.statusCode, 200, mapped.body);
    assert.equal(mapped.json().total_entries, 2);
    for (const expected of [['c'], [], ['d', 'e']]) {
      const response = await api.app.inject({
        method: 'POST', url: `/api/v2/dags/${dagId}/clearTaskInstances`, headers: { authorization: 'Bearer token' },
        payload: { dag_run_id: 'run', task_ids: ['source'], include_downstream: true, only_failed: false, dry_run: false },
      });
      assert.equal(response.statusCode, 200, response.body);
      const scheduler = new SchedulerService({ dags: [dag], metadataStore: store });
      try { await scheduler.runOnce(); } finally { await scheduler.stop(); }
      assert.equal((await store.getDagRun(dagId, 'run')).state, 'success');
      assert.deepEqual((await store.listTaskInstances(dagId, 'run'))
        .filter((item) => item.taskId === 'files.work' && item.state === 'success')
        .sort((a, b) => a.mapIndex - b.mapIndex).map((item) => item.result), expected);
    }
  } finally {
    try { await store.deleteDagDefinition(dagId); } finally { await api.close(); await store.close(); }
  }
});

for (const remote of [false, true]) test(`mapped groups run in pinned ${remote ? 'remote' : 'local'} workers`,
  { timeout: 90_000 }, async () => {
    const directory = await mkdtemp(join(tmpdir(), 'airflow-mapped-group-'));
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
        import { DAG, mappedTaskGroup, task, taskGroup } from ${JSON.stringify(new URL('../dist/index.js', import.meta.url).href)};
        const source = task('source', () => ['a', 'b']);
        const files = mappedTaskGroup('files', { file: source.output.map((file) => file.toUpperCase()) }, ({ file }) => {
          const first = task('first', (_, args) => args.file).partial({ file });
          return taskGroup('nested', () =>
            task('second', ({ xcom }, args) => [args.file, xcom.pull('files.first')]).partial({ file }).dependsOn(first));
        });
        const report = task('report', ({ xcom }) => xcom.pull('files.nested.second')).dependsOn(files);
        export const dag = new DAG({ dagId: 'pinned_group', tasks: [source, files, report] });
      `);
      await processor.runOnce();
      const created = await api.app.inject({
        method: 'POST', url: '/api/v2/dags/pinned_group/dagRuns',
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
      const instances = await store.listTaskInstances('pinned_group', 'run');
      assert.equal((await store.getDagRun('pinned_group', 'run')).state, 'success',
        JSON.stringify(instances.map(({ taskId, mapIndex, state, error }) => ({ taskId, mapIndex, state, error }))));
      assert.deepEqual(instances.find((item) => item.taskId === 'report').result, [['A', 'A'], ['B', 'B']]);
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
