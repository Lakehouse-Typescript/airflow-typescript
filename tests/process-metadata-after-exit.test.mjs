import assert from 'node:assert/strict';
import childProcess from 'node:child_process';
import { chmod, mkdir, mkdtemp, readdir, rm, writeFile } from 'node:fs/promises';
import { syncBuiltinESMExports } from 'node:module';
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

test('process completion waits for execution metadata and propagates a late failure', { timeout: 30_000 }, async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airflow-metadata-after-exit-'));
  const root = join(directory, 'dags');
  const originalFork = childProcess.fork;
  try {
    await mkdir(root);
    await writeFile(join(root, 'dag.mjs'), `
      import { DAG, task } from ${JSON.stringify(new URL('../dist/index.js', import.meta.url).href)};
      export const dag = new DAG({ dagId: 'metadata_after_exit', tasks: [task('work', () => 42)] });
    `);
    const snapshot = await new DagDirectorySource({ rootDir: root, bundleCacheDir: join(directory, 'cache') }).load();
    assert.deepEqual(snapshot.importErrors, []);
    const work = snapshot.dags[0].dag.tasks[0];

    for (const outcome of ['success', 'late_failure', 'cancelled']) {
      let closed, metadataStarted, completeMetadata, failMetadata;
      const controller = new AbortController();
      const workerClosed = new Promise((resolve) => { closed = resolve; });
      const metadataReceived = new Promise((resolve) => { metadataStarted = resolve; });
      const metadataSaved = new Promise((resolve, reject) => { completeMetadata = resolve; failMetadata = reject; });
      childProcess.fork = (...args) => {
        const child = originalFork(...args);
        child.once('close', closed);
        return child;
      };
      syncBuiltinESMExports();
      const failure = new Error('Metadata storage unavailable after exit');
      const result = new ProcessTaskRunner({ killedTaskCleanupTimeMs: 0 }).run(work, {
        dagId: 'metadata_after_exit', runId: 'run', taskId: 'work', tryNumber: 1, mapIndex: -1,
        logicalDate: null, partitionKey: null, partitionDate: null, dataIntervalStart: null, dataIntervalEnd: null,
        dagRun: { dagId: 'metadata_after_exit', runId: 'run' }, taskInstance: { taskId: 'work' }, params: {},
        xcomValues: new Map(), mappedTaskLengths: new Map(), triggerEvent: undefined,
        onExecutionMetadata(metadata) {
          assert.ok(metadata.pid > 0);
          metadataStarted();
          return metadataSaved;
        },
      }, {}, controller.signal);
      await metadataReceived;
      if (outcome === 'cancelled') {
        const rejected = assert.rejects(result, /Run cancelled/);
        controller.abort(new Error('Run cancelled'));
        failMetadata(failure);
        await rejected;
        await workerClosed;
        continue;
      }
      await workerClosed;
      if (outcome === 'late_failure') {
        failMetadata(failure);
        await assert.rejects(result, (error) => error === failure);
      } else {
        completeMetadata();
        assert.equal(await result, 42);
      }
    }
  } finally {
    childProcess.fork = originalFork;
    syncBuiltinESMExports();
    await makeWritable(directory);
    await rm(directory, { recursive: true, force: true });
  }
});
