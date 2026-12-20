import assert from 'node:assert/strict';
import { fork } from 'node:child_process';
import { once } from 'node:events';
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

test('worker execution metadata failures stop the task for synchronous and asynchronous callbacks', {
  timeout: 20_000,
}, async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airflow-metadata-failure-'));
  const root = join(directory, 'dags');
  try {
    await mkdir(root);
    await writeFile(join(root, 'dag.mjs'), `
      import { DAG, task } from ${JSON.stringify(new URL('../dist/index.js', import.meta.url).href)};
      export const dag = new DAG({ dagId: 'metadata_failure', tasks: [task('work', () => 42)] });
    `);
    const snapshot = await new DagDirectorySource({ rootDir: root, bundleCacheDir: join(directory, 'cache') }).load();
    assert.deepEqual(snapshot.importErrors, []);
    const work = snapshot.dags[0].dag.tasks[0];
    const runner = new ProcessTaskRunner({ killedTaskCleanupTimeMs: 0 });
    const failure = new Error('Metadata storage unavailable');
    for (const asynchronous of [false, true]) {
      let metadata;
      const record = (value) => {
        metadata = value;
        if (asynchronous) return Promise.reject(failure);
        throw failure;
      };
      await assert.rejects(runner.run(work, {
        dagId: 'metadata_failure', runId: 'run', taskId: 'work', mapIndex: -1,
        xcomValues: new Map(), onExecutionMetadata: record,
      }, {}), (error) => error === failure);
      assert.ok(Number.isSafeInteger(metadata.pid) && metadata.pid > 0);
    }
  } finally {
    await makeWritable(directory);
    await rm(directory, { recursive: true, force: true });
  }
});

test('pinned workers report missing DAGs, tasks and deadline callbacks', { timeout: 60_000 }, async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airflow-worker-selection-'));
  const root = join(directory, 'dags');
  const cache = join(directory, 'cache');
  try {
    await mkdir(root);
    await writeFile(join(root, 'dag.mjs'), `
      import { DAG, task } from ${JSON.stringify(new URL('../dist/index.js', import.meta.url).href)};
      export const dag = new DAG({ dagId: 'selection', tasks: [task('work', () => 42)] });
    `);
    const snapshot = await new DagDirectorySource({ rootDir: root, bundleCacheDir: cache }).load();
    assert.deepEqual(snapshot.importErrors, []);
    const source = { dagId: 'selection', sourceRoot: root, bundleCacheDir: cache,
      bundleName: snapshot.bundle.bundleName, bundleVersion: snapshot.bundle.bundleVersion };
    for (const [request, message] of [
      [{ type: 'task', dagId: 'missing', taskId: 'work' }, /DAG "missing" was not found/],
      [{ type: 'task', dagId: 'selection', taskId: 'missing' }, /Task "missing" was not found/],
      [{ type: 'deadline_callback', dagId: 'selection', deadlineName: 'missing' }, /Deadline callback "missing" was not found/],
    ]) {
      const child = fork(new URL('../dist/executor/task-worker.js', import.meta.url), [], {
        stdio: ['ignore', 'ignore', 'pipe', 'ipc'], serialization: 'advanced',
      });
      const closed = once(child, 'close');
      let stderr = '';
      child.stderr.setEncoding('utf8');
      child.stderr.on('data', (chunk) => { stderr += chunk; });
      try {
        const reply = Promise.race([once(child, 'message'), closed.then(([code, signal]) => {
          throw new Error(`Worker closed before replying (${code ?? signal}): ${stderr}`);
        })]);
        child.send({ ...request, source });
        const [response] = await reply;
        assert.equal(response.type, 'task_reply');
        assert.equal(response.reply.ok, false);
        assert.match(response.reply.error.message, message);
        assert.deepEqual(await closed, [0, null]);
      } finally {
        if (child.exitCode === null) child.kill();
        await closed;
      }
    }
  } finally {
    await makeWritable(directory);
    await rm(directory, { recursive: true, force: true });
  }
});
