import assert from 'node:assert/strict';
import { chmod, mkdir, mkdtemp, readdir, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { DagDirectorySource, ProcessTaskRunner } from '../dist/index.js';

async function makeWritable(directory) {
  await chmod(directory, 0o755);
  for (const entry of await readdir(directory, { withFileTypes: true })) {
    if (entry.isDirectory()) await makeWritable(join(directory, entry.name));
  }
}

test('a worker exiting before its reply reports the exit and leaves the runner usable', { timeout: 30_000 }, async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airflow-worker-exit-'));
  const root = join(directory, 'dags');
  try {
    await mkdir(root);
    await writeFile(join(root, 'dag.mjs'), `
      import { DAG, task } from ${JSON.stringify(new URL('../dist/index.js', import.meta.url).href)};
      export const dag = new DAG({ dagId: 'worker_exit', tasks: [
        task('exit', () => process.exit(23)), task('complete', () => 42),
      ] });
    `);
    const snapshot = await new DagDirectorySource({ rootDir: root, bundleCacheDir: join(directory, 'cache') }).load();
    assert.deepEqual(snapshot.importErrors, []);
    const [exit, complete] = snapshot.dags[0].dag.tasks;
    const runner = new ProcessTaskRunner({ killedTaskCleanupTimeMs: 0 });
    const context = {
      dagId: 'worker_exit', runId: 'run', taskId: 'exit', tryNumber: 1, mapIndex: -1,
      logicalDate: null, partitionKey: null, partitionDate: null, dataIntervalStart: null, dataIntervalEnd: null,
      dagRun: { dagId: 'worker_exit', runId: 'run' }, taskInstance: { taskId: 'exit' }, params: {},
      xcomValues: new Map(), mappedTaskLengths: new Map(), triggerEvent: undefined,
    };
    await assert.rejects(runner.run(exit, context, {}), /exited before replying \(code 23, signal none\)/);
    assert.equal(await runner.run(complete, { ...context, taskId: 'complete' }, {}), 42);
  } finally {
    await makeWritable(directory);
    await rm(directory, { recursive: true, force: true });
  }
});
