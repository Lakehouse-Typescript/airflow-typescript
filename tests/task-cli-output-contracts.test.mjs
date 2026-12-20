import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { createSqliteMetadataStore, DAG, LocalExecutor, task } from '../dist/index.js';
import { runTaskCli } from '../dist/task-cli.js';
import { createManualDagRun } from '../dist/manual-dag-run-service.js';

test('task CLI explains dependencies and renders fields in plain output', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'airflow-task-cli-'));
  const file = join(directory, 'metadata.db');
  const store = createSqliteMetadataStore(file);
  const lines = [];
  t.mock.method(console, 'log', (...args) => lines.push(args.join(' ')));
  const call = async (...args) => {
    lines.length = 0;
    await runTaskCli([...args, '--database', 'sqlite:' + file]);
    return lines.join('\n');
  };
  const first = task('first', () => 1);
  const report = task('report', () => 2, { templateFields: ['query'] })
    .partial({ query: 'SELECT {{ params.region }}' }).dependsOn(first);
  const dag = new DAG({ dagId: 'cli_output', tasks: [first, report], params: { region: 'eu' } });
  try {
    await new LocalExecutor({ metadataStore: store }).run(dag, { runId: 'run' });
    await store.db.updateTable('dag_runs').set({ state: 'running', end_date: null })
      .where('dag_id', '=', dag.dagId).where('run_id', '=', 'run').execute();
    const update = (id, state) => store.db.updateTable('task_instances').set({ state, end_date: null })
      .where('dag_id', '=', dag.dagId).where('run_id', '=', 'run').where('task_id', '=', id).execute();
    await update('first', 'none');
    await update('report', 'none');
    assert.match(await call('failed-deps', dag.dagId, 'first', 'run'), /dependencies are all met/);
    assert.match(await call('failed-deps', dag.dagId, 'report', 'run'), /Trigger Rule/);
    await update('first', 'failed');
    assert.match(await call('failed-deps', dag.dagId, 'report', 'run'), /first=\[failed\]/);
    const rendered = await call('render', dag.dagId, 'report', 'run');
    assert.match(rendered, /--- query ---/);
    assert.match(rendered, /SELECT eu/);
    for (const value of ['-2', '1.5', '9007199254740992']) {
      await assert.rejects(call('state', dag.dagId, 'report', 'run', '--map-index', value), /--map-index/);
    }
    await assert.rejects(call('list', dag.dagId, '--bundle-name', 'other'), /selected bundle/);
    await assert.rejects(call('render', dag.dagId, 'report', 'missing'), /existing run ID or an ISO/);
    await assert.rejects(call('state', dag.dagId, 'report', 'run', '--region-id', 'loop'), /provided together/);
    assert.match(await call('state', dag.dagId, 'first', 'run'), /failed/);
    assert.match(await call('state', dag.dagId, 'first', 'run', '--map-index', '-1'), /failed/);
    await assert.rejects(call('state', dag.dagId), /Invalid arguments/);
  } finally {
    await store.close();
    await rm(directory, { recursive: true, force: true });
  }
});

test('task CLI checks the bundle recorded on a historical run', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airflow-task-cli-bundle-'));
  const file = join(directory, 'metadata.db');
  const store = createSqliteMetadataStore(file);
  const dag = new DAG({ dagId: 'historical_bundle', tasks: [task('work', () => 1)] });
  const bundle = { bundleName: 'current', bundleVersion: 'a'.repeat(64), archive: 'archive' };
  try {
    await store.saveDagDefinition(dag.toDefinition(), new Date(), {
      root: directory, file: join(directory, 'dag.mjs'), bundleName: bundle.bundleName, bundleVersion: bundle.bundleVersion,
    }, bundle);
    await createManualDagRun(store, { dagId: dag.dagId, runId: 'run', logicalDate: null, triggeredBy: 'cli' });
    await store.db.updateTable('dag_runs').set({ bundle_name: 'previous' })
      .where('dag_id', '=', dag.dagId).where('run_id', '=', 'run').execute();
    await assert.rejects(runTaskCli(['state', dag.dagId, 'work', 'run', '--bundle-name', 'current',
      '--database', 'sqlite:' + file]), /DAG run does not belong to the selected bundle/);
  } finally { await store.close(); await rm(directory, { recursive: true, force: true }); }
});
