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
test('pinned workers resolve environment connections without calling the runtime API', { timeout: 30_000 }, async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airflow-worker-connection-'));
  const root = join(directory, 'dags');
  const key = 'AIRFLOW_CONN_EXAMPLE';
  const previous = process.env[key];
  try {
    process.env[key] = JSON.stringify({ conn_type: 'postgres', host: 'db.example', login: 'demo' });
    await mkdir(root);
    await writeFile(join(root, 'dag.mjs'), `
      import { DAG, task } from ${JSON.stringify(new URL('../dist/index.js', import.meta.url).href)};
      const work = task('work', async ({ client }) => {
        const connection = await client.getConnection('example');
        return { type: connection.type, host: connection.host };
      });
      export const dag = new DAG({ dagId: 'worker_connection', tasks: [work] });
    `);
    const snapshot = await new DagDirectorySource({ rootDir: root, bundleCacheDir: join(directory, 'cache') }).load();
    assert.deepEqual(snapshot.importErrors, []);
    const work = snapshot.dags[0].dag.tasks[0];
    const context = { dagId: 'worker_connection', runId: 'run', taskId: 'work', tryNumber: 1, mapIndex: -1,
      logicalDate: null, partitionKey: null, partitionDate: null, dataIntervalStart: null, dataIntervalEnd: null,
      dagRun: { dagId: 'worker_connection', runId: 'run' }, taskInstance: { taskId: 'work' }, params: {},
      xcomValues: new Map(), mappedTaskLengths: new Map(), triggerEvent: undefined };
    const runner = new ProcessTaskRunner({ runtimeApiHandler: async () => { throw new Error('Unexpected runtime request'); } });
    assert.deepEqual(await runner.run(work, context, {}), { type: 'postgres', host: 'db.example' });
  } finally {
    if (previous === undefined) delete process.env[key]; else process.env[key] = previous;
    await makeWritable(directory);
    await rm(directory, { recursive: true, force: true });
  }
});
