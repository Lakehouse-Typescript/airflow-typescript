import assert from 'node:assert/strict';
import { fork } from 'node:child_process';
import { once } from 'node:events';
import { chmod, mkdir, mkdtemp, readFile, readdir, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { DagDirectorySource } from '../dist/index.js';

async function makeWritable(directory) {
  await chmod(directory, 0o755);
  for (const entry of await readdir(directory, { withFileTypes: true })) {
    if (entry.isDirectory()) await makeWritable(join(directory, entry.name));
  }
}

test('disconnecting a worker aborts its task and rejects pending resource requests', { timeout: 30_000 }, async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airflow-worker-disconnect-'));
  const root = join(directory, 'dags');
  const cache = join(directory, 'cache');
  const marker = join(directory, 'outcome.json');
  let child;
  let exited;
  try {
    await mkdir(root);
    await writeFile(join(root, 'dag.mjs'), `
      import { writeFile } from 'node:fs/promises';
      import { DAG, task } from ${JSON.stringify(new URL('../dist/index.js', import.meta.url).href)};
      const work = task('work', async ({ client, signal }) => {
        try { await client.getVariable('example'); }
        catch (error) {
          await writeFile(${JSON.stringify(marker)}, JSON.stringify({ message: error.message, aborted: signal.aborted }));
          throw error;
        }
      });
      export const dag = new DAG({ dagId: 'disconnect', tasks: [work] });
    `);
    const snapshot = await new DagDirectorySource({ rootDir: root, bundleCacheDir: cache }).load();
    assert.deepEqual(snapshot.importErrors, []);
    const source = { dagId: 'disconnect', sourceRoot: root, bundleCacheDir: cache,
      bundleName: snapshot.bundle.bundleName, bundleVersion: snapshot.bundle.bundleVersion };
    child = fork(new URL('../dist/executor/task-worker.js', import.meta.url), [], {
      stdio: ['ignore', 'ignore', 'pipe', 'ipc'], serialization: 'advanced',
    });
    exited = once(child, 'exit');
    let stderr = '';
    child.stderr.setEncoding('utf8');
    child.stderr.on('data', (chunk) => { stderr += chunk; });
    const drained = once(child.stderr, 'close');
    const request = once(child, 'message');
    child.send({
      type: 'task', source, dagId: 'disconnect', taskId: 'work', arguments_: {},
      xcomRuntimeEnabled: false, taskClientRuntimeEnabled: true,
      context: { dagId: 'disconnect', runId: 'run', taskId: 'work', tryNumber: 1, mapIndex: -1,
        logicalDate: null, partitionKey: null, partitionDate: null, dataIntervalStart: null, dataIntervalEnd: null,
        dagRun: { dagId: 'disconnect', runId: 'run' }, taskInstance: { taskId: 'work' },
        params: {}, xcomValues: new Map(), mappedTaskLengths: new Map() },
    });
    const [message] = await Promise.race([request, exited.then(() => { throw new Error('Worker exited before requesting a variable.'); })]);
    assert.equal(message.type, 'runtime_request');
    assert.equal(message.request.operation, 'variable_get');
    child.disconnect();
    const exit = await exited;
    await drained;
    assert.deepEqual(exit, [1, null]);
    assert.doesNotMatch(stderr, /ERR_IPC_DISCONNECTED|Unhandled 'error' event/);
    assert.deepEqual(JSON.parse(await readFile(marker, 'utf8')), {
      message: 'Task runtime API connection closed.', aborted: true,
    });
  } finally {
    if (child && child.exitCode === null && child.signalCode === null) child.kill();
    if (exited) await exited;
    await makeWritable(directory);
    await rm(directory, { recursive: true, force: true });
  }
});
