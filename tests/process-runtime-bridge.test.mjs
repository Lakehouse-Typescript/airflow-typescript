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

test('pinned tasks bridge partial resource runtimes and report unavailable operations', { timeout: 60_000 }, async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airflow-runtime-bridge-'));
  const root = join(directory, 'dags');
  const calls = [];
  try {
    await mkdir(root);
    await writeFile(join(root, 'dag.mjs'), `
      import { DAG, task } from ${JSON.stringify(new URL('../dist/index.js', import.meta.url).href)};
      const work = task('work', async ({ xcom, client }) => {
        await xcom.pushAsync('checkpoint', 5);
        const pulled = await xcom.pullAsync('other');
        const taskHas = await client.taskStateStore.has('present');
        const assetHas = await client.assetStateStore.has('file://orders', 'missing');
        const operations = [
          () => client.getXCom({ taskId: 'other', key: 'value' }),
          () => client.setXCom({ taskId: 'other', key: 'value', value: 1 }),
          () => client.getExternalTaskStates({ dagId: 'other', logicalDates: ['2026-01-01'] }),
          () => client.getDagRunState({ dagId: 'other', runId: 'run' }),
          () => client.triggerDagRun({ dagId: 'other', runId: 'run', logicalDate: null,
            runAfter: '2026-01-01', conf: {}, resetDagRun: false, failWhenDagIsPaused: true }),
        ];
        const errors = [];
        for (const operation of operations) {
          try { await operation(); errors.push('unexpected success'); }
          catch (error) { errors.push(error.message); }
        }
        return { pulled, taskHas, assetHas, errors };
      });
      export const dag = new DAG({ dagId: 'bridge', tasks: [work] });
    `);
    const snapshot = await new DagDirectorySource({ rootDir: root, bundleCacheDir: join(directory, 'cache') }).load();
    assert.deepEqual(snapshot.importErrors, []);
    const work = snapshot.dags[0].dag.tasks[0];
    const context = {
      dagId: 'bridge', runId: 'run', taskId: 'work', tryNumber: 1, mapIndex: -1,
      logicalDate: null, partitionKey: null, partitionDate: null, dataIntervalStart: null, dataIntervalEnd: null,
      dagRun: { dagId: 'bridge', runId: 'run' }, taskInstance: { taskId: 'work' }, params: {},
      xcomValues: new Map(), mappedTaskLengths: new Map(), triggerEvent: undefined,
      xcomRuntime: {
        async push(key, value) { calls.push(['push', key, value]); },
        async pull(taskId, key) {
          calls.push(['pull', taskId, key]);
          return [{ mapIndex: -1, regionId: null, regionIndex: null, value: 7 }];
        },
      },
      taskClientRuntime: {
        async getTaskStateStoreValue(scope, key) { calls.push(['task', scope.taskId, key]); return { exists: true, value: 1 }; },
        async getAssetStateStoreValue(scope, asset, key) {
          calls.push(['asset', scope.taskId, asset.value, key]); return { exists: false, value: null };
        },
      },
    };
    const result = await new ProcessTaskRunner().run(work, context, {});
    assert.deepEqual([result.pulled, result.taskHas, result.assetHas], [7, true, false]);
    assert.deepEqual(result.errors, [
      'XCom reads are not available for this execution.', 'XCom writes are not available for this execution.',
      'External task state reads are not available for this execution.', 'DAG run state reads are not available for this execution.',
      'DAG triggering is not available for this execution.',
    ]);
    assert.deepEqual(calls, [
      ['push', 'checkpoint', 5], ['pull', 'other', 'return_value'], ['task', 'work', 'present'],
      ['asset', 'work', 'file://orders', 'missing'],
    ]);
  } finally {
    await makeWritable(directory);
    await rm(directory, { recursive: true, force: true });
  }
});
