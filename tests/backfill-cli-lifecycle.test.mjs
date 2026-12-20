import assert from 'node:assert/strict';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { createSqliteMetadataStore, DAG, LocalExecutor, task } from '../dist/index.js';
import { runBackfillCli } from '../dist/backfill-cli.js';
import { runDagCli } from '../dist/dag-cli.js';
import { runTaskCli } from '../dist/task-cli.js';

test('backfill CLI previews and manages a scheduled DAG', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'airflow-backfill-cli-'));
  const file = join(directory, 'metadata.db');
  const database = 'sqlite:' + file;
  const store = createSqliteMetadataStore(file);
  const lines = [];
  t.mock.method(console, 'log', (...args) => lines.push(args.join(' ')));
  const call = async (fn, ...args) => {
    lines.length = 0;
    await fn([...args, '--database', database, '--output', 'json']);
    return JSON.parse(lines.at(-1));
  };
  try {
    const dag = new DAG({ dagId: 'daily', schedule: '@daily', startDate: new Date('2026-01-01T00:00:00Z'),
      tasks: [task('first', () => 1), task('second', () => 2)] });
    await store.saveDagDefinition(dag.toDefinition());
    const confFile = join(directory, 'conf.json');
    await writeFile(confFile, '{"region":"eu"}');
    const options = ['--dag-id', 'daily', '--from-date', '2026-01-02', '--to-date', '2026-01-04'];
    const preview = await call(runBackfillCli, 'create', ...options, '--dry-run');
    assert.ok(preview.length >= 2);
    const created = (await call(runBackfillCli, 'create', ...options, '--dag-run-conf-file', confFile,
      '--max-active-runs', '2', '--run-backwards', '--no-run-on-latest-version'))[0];
    const id = String(created.id);
    assert.equal(created.dag_id, 'daily');
    assert.equal(created.run_backwards, true);
    assert.equal((await call(runBackfillCli, 'get', id, '--show-conf'))[0].dag_run_conf.region, 'eu');
    assert.equal((await call(runBackfillCli, 'list', 'daily', '--limit', '1', '--order-by', '-id')).length, 1);
    const runs = await call(runBackfillCli, 'list-runs', id, '--order-by', '-sort_ordinal', '--limit', '2');
    assert.equal(runs.length, 2);
    assert.ok(runs[0].sort_ordinal > runs[1].sort_ordinal);
    assert.equal((await call(runBackfillCli, 'pause', id))[0].is_paused, true);
    assert.equal((await call(runBackfillCli, 'unpause', id))[0].is_paused, false);
    assert.equal((await call(runBackfillCli, 'cancel', id, '--yes'))[0].state, 'cancelled');
    await assert.rejects(call(runBackfillCli, 'create', ...options, '--run-on-latest-version', '--no-run-on-latest-version'), /version option/);
    await assert.rejects(call(runBackfillCli, 'create', ...options, '--dag-run-conf', '[]'), /JSON object/);
    await assert.rejects(call(runBackfillCli, 'list-runs', '0'), /positive safe integer/);
    await assert.rejects(call(runBackfillCli, 'list', 'daily', '--order-by', 'bad'), /order-by/);
  } finally { await store.close(); await rm(directory, { recursive: true, force: true }); }
});

test('DAG and task CLI selectors preview and apply changes', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'airflow-dag-cli-'));
  const file = join(directory, 'metadata.db');
  const database = 'sqlite:' + file;
  const store = createSqliteMetadataStore(file);
  const lines = [];
  t.mock.method(console, 'log', (...args) => lines.push(args.join(' ')));
  const call = async (fn, ...args) => {
    lines.length = 0;
    await fn([...args, '--database', database, '--output', 'json']);
    return JSON.parse(lines.at(-1));
  };
  try {
    const dags = new Map();
    for (const dagId of ['report_one', 'report_two']) {
      const first = task('first', () => 1);
      const second = task('second', () => 2).dependsOn(first);
      const dag = new DAG({ dagId, schedule: '@daily', startDate: new Date('2026-01-01T00:00:00Z'), tasks: [first, second] });
      dags.set(dagId, dag);
      await store.saveDagDefinition(dag.toDefinition());
    }
    assert.equal((await call(runDagCli, 'pause', '^report_', '--treat-dag-id-as-regex', '--yes')).length, 2);
    assert.equal((await call(runDagCli, 'list', '--paused', '--columns', 'dag_id,is_paused')).length, 2);
    assert.equal((await call(runDagCli, 'unpause', 'report_one', 'report_two', '--yes')).length, 2);
    const run = (await call(runDagCli, 'trigger', 'report_one', '--run-id', 'manual', '--logical-date', '2026-01-02T00:00:00Z',
      '--conf', '{"region":"eu"}', '--note', 'scheduled review'))[0];
    assert.equal(run.dag_run_id, 'manual');
    assert.equal((await call(runDagCli, 'state', 'report_one', '2026-01-02T00:00:00Z'))[0].dag_run_id, 'manual');
    assert.equal((await call(runDagCli, 'list-runs', 'report_one', '--state', 'queued', '--no-backfill')).length, 1);
    assert.equal((await call(runDagCli, 'next-execution', 'report_one', '--num-executions', '2', '--table')).length, 2);
    await call(runDagCli, 'trigger', 'report_two', '--run-id', 'manual', '--logical-date', '2026-01-02T00:00:00Z');
    for (const [dagId, dag] of dags) {
      await new LocalExecutor({ metadataStore: store }).runPersisted(dag, await store.getDagRunRecord(dagId, 'manual'));
    }
    const preview = await call(runTaskCli, 'clear', '^report_', '--dag-regex', '--task-regex', 'first', '--downstream', '--dry-run');
    assert.equal(preview.length, 4);
    const cleared = await call(runTaskCli, 'clear', 'report_one', '--task-regex', 'first', '--downstream', '--yes');
    assert.equal(cleared.length, 2);
    assert.equal((await call(runDagCli, 'clear', 'report_one', '--run-id', 'manual', '--yes'))[0].state, 'cleared');
    await assert.rejects(call(runDagCli, 'pause', '[', '--treat-dag-id-as-regex', '--yes'), /Invalid/);
    await assert.rejects(call(runTaskCli, 'state', 'report_one', 'first', 'manual', '--region-id', 'loop'), /provided together/);
    assert.equal((await call(runDagCli, 'delete', 'report_two', '--yes'))[0].deleted, true);
  } finally { await store.close(); await rm(directory, { recursive: true, force: true }); }
});
