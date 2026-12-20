import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { createSqliteMetadataStore, CronPartitionTimetable, DAG, LocalExecutor, task } from '../dist/index.js';
import { runDagCli } from '../dist/dag-cli.js';
import { selectDagRunsForClear } from '../dist/dag-run-clear-service.js';

test('DAG clear CLI selects partition keys and local date bounds', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'airflow-partition-clear-'));
  const file = join(directory, 'metadata.db');
  const store = createSqliteMetadataStore(file);
  const lines = [];
  t.mock.method(console, 'log', (...args) => lines.push(args.join(' ')));
  const clear = async (...args) => {
    lines.length = 0;
    await runDagCli(['clear', 'partitioned', ...args, '--database', 'sqlite:' + file, '--output', 'json']);
    return lines.length ? JSON.parse(lines.at(-1)) : [];
  };
  try {
    const dag = new DAG({ dagId: 'partitioned',
      schedule: new CronPartitionTimetable('@daily', { timezone: 'America/New_York' }),
      tasks: [task('work', () => 1)] });
    const executor = new LocalExecutor({ metadataStore: store });
    for (const day of [1, 2, 3]) {
      const date = new Date(`2026-01-0${day}T05:00:00Z`);
      await executor.run(dag, { runId: 'run_' + day, logicalDate: date,
        partitionKey: 'day_' + day, partitionDate: date });
    }
    const second = await store.getTaskInstance('partitioned', 'run_2', 'work');
    assert.equal((await store.patchTaskInstances([], [second], { newState: 'failed' })).state, 'updated');

    assert.deepEqual((await clear('--partition-key', 'day_2', '--dry-run', '--only-failed'))
      .map((row) => [row.dag_run_id, row.task_instances]), [['run_2', 1]]);
    const range = await clear('--partition-date-start', '2026-01-01', '--partition-date-end', '2026-01-02', '--dry-run');
    assert.deepEqual(range.map((row) => row.dag_run_id), ['run_1', 'run_2']);
    const last = await clear('--partition-date-start', '2026-01-03', '--dry-run');
    assert.deepEqual(last.map((row) => row.dag_run_id), ['run_3']);
    await assert.rejects(clear('--partition-date-start', '2026-01-03', '--partition-date-end', '2026-01-01'), /on or before/);

    const applied = await clear('--partition-key', 'day_2', '--only-failed', '--keep-task-state', '--yes');
    assert.equal(applied[0].task_instances, 1);
    assert.equal((await store.getTaskInstance('partitioned', 'run_2', 'work')).state, 'none');
    assert.equal((await store.getTaskInstance('partitioned', 'run_1', 'work')).state, 'success');
    assert.deepEqual(await clear('--run-id', 'missing', '--dry-run'), []);
  } finally {
    await store.close();
    await rm(directory, { recursive: true, force: true });
  }
});

test('partition clear reads every page and stops on an empty page', async () => {
  const calls = [];
  const first = Array.from({ length: 500 }, (_, i) => ({ id: i }));
  const store = {
    async listDagRunBatchRecords(options) {
      calls.push(options);
      return options.pageOffset === 0 ? { items: first, totalEntries: 900 } : { items: [], totalEntries: 900 };
    },
  };
  const end = new Date('2026-01-02T00:00:00Z');
  assert.equal((await selectDagRunsForClear(store, 'dag', { partitionDateEnd: end })).length, 500);
  assert.deepEqual(calls.map((options) => options.pageOffset), [0, 500]);
  assert.equal(+calls[0].partitionDateLt, +end + 1);
  await assert.rejects(selectDagRunsForClear(store, 'dag', {}), /bound is required/);
});
