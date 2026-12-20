import assert from 'node:assert/strict';
import { chmod, mkdir, mkdtemp, readdir, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { DagDirectorySource, ProcessTaskRunner } from '../dist/index.js';
import { getDagSourceDescriptor, registerDagSourceDescriptor } from '../dist/dag-directory.js';

async function makeWritable(directory) {
  await chmod(directory, 0o755);
  for (const entry of await readdir(directory, { withFileTypes: true })) {
    if (entry.isDirectory()) await makeWritable(join(directory, entry.name));
  }
}

test('pinned workers preserve policy and rendering failures and isolate callback errors', { timeout: 120_000 }, async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'airflow-pinned-errors-'));
  const root = join(directory, 'dags');
  try {
    await mkdir(root);
    await writeFile(join(root, 'dag.mjs'), `
      import { DAG, task } from ${JSON.stringify(new URL('../dist/index.js', import.meta.url).href)};
      const work = task('work', (_, { value }) => value, {
        mapIndexTemplate: '{{ "" }}',
        retryPolicy: { evaluate() { throw new RangeError('policy failed'); } },
        onExecuteCallback: [() => { throw new Error('task callback failed'); },
          (context) => context.xcom.push('task_callback', 'continued')],
      }).expand({ value: [1] });
      export const dag = new DAG({ dagId: 'worker_errors', tasks: [work, task('plain', () => 1)],
        onSuccessCallback: [() => { throw new Error('dag callback failed'); },
          (context) => context.xcom.push('dag_callback', 'continued')] });
    `);
    const snapshot = await new DagDirectorySource({ rootDir: root, bundleCacheDir: join(directory, 'cache') }).load();
    assert.deepEqual(snapshot.importErrors, []);
    const dag = snapshot.dags[0].dag;
    const work = dag.tasks.find((task) => task.taskId === 'work');
    const plain = dag.tasks.find((task) => task.taskId === 'plain');
    const logs = [];
    const context = (taskId) => ({
      dagId: dag.dagId, runId: 'run', taskId, tryNumber: 1, mapIndex: 0,
      logicalDate: null, partitionKey: null, partitionDate: null, dataIntervalStart: null, dataIntervalEnd: null,
      dagRun: { dagId: dag.dagId, runId: 'run' }, taskInstance: { taskId }, params: {},
      xcomValues: new Map(), mappedTaskLengths: new Map(), triggerEvent: undefined,
      writeTaskLog: (stream, content) => logs.push([stream, content]),
    });
    const runner = new ProcessTaskRunner();
    const taskContext = context('work');
    const dagContext = context('work');
    t.mock.method(process.stderr, 'write', () => true);
    await Promise.all([
      runner.runTaskCallbacks(work, 'execute', taskContext),
      runner.runDagCallbacks(dag, work, 'success', dagContext),
      assert.rejects(runner.runRetryPolicy(work, new Error('task failed'), 1, 2, context('work')),
        { name: 'RangeError', message: 'policy failed' }),
      assert.rejects(runner.runRetryPolicy(plain, new Error('task failed'), 1, 2, context('plain')),
        /Retry policy.*was not found/),
      assert.rejects(runner.renderMapIndex(work, context('work'), { value: 1 }), /must render a non-empty string/),
    ]);
    assert.deepEqual([...taskContext.xcomValues.values()], ['continued']);
    assert.deepEqual([...dagContext.xcomValues.values()], ['continued']);
    const errors = logs.filter(([stream]) => stream === 'stderr').map(([, content]) => content).join('');
    assert.match(errors, /on_execute_callback failed.*task callback failed/s);
    assert.match(errors, /DAG on_success_callback failed.*dag callback failed/s);

    const descriptor = getDagSourceDescriptor(dag);
    registerDagSourceDescriptor(dag, { ...descriptor, bundleVersion: 'f'.repeat(64) });
    await Promise.all([
      assert.rejects(runner.runTaskCallbacks(work, 'execute', context('work')), /ENOENT/),
      assert.rejects(runner.runDagCallbacks(dag, work, 'success', context('work')), /ENOENT/),
      assert.rejects(runner.runRetryPolicy(work, new Error('task failed'), 1, 2, context('work')), /ENOENT/),
    ]);
  } finally {
    await makeWritable(directory);
    await rm(directory, { recursive: true, force: true });
  }
});
