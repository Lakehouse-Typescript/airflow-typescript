import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { gzipSync } from 'node:zlib';
import { mkdtemp, readFile, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { createSqliteMetadataStore, DAG, task } from '../dist/index.js';
import { runDagCli } from '../dist/dag-cli.js';

test('DAG graph commands write DOT to stdout when no destination is selected', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'airflow-dag-dot-'));
  const file = join(directory, 'metadata.db');
  const store = createSqliteMetadataStore(file);
  const output = [];
  const write = t.mock.method(process.stdout, 'write', (chunk) => { output.push(String(chunk)); return true; });
  try {
    const first = task('first', () => 1);
    const second = task('second', () => 2).dependsOn(first);
    const dag = new DAG({ dagId: 'dot_graph', tasks: [first, second] });
    await store.saveDagDefinition(dag.toDefinition());
    for (const args of [['show', dag.dagId], ['show-dependencies']]) {
      output.length = 0;
      await runDagCli([...args, '--database', 'sqlite:' + file]);
      assert.match(output.join(''), /digraph/);
    }
    output.length = 0;
    const graph = join(directory, 'graph.dot');
    await runDagCli(['show', dag.dagId, '--database', 'sqlite:' + file, '--save', graph]);
    assert.deepEqual(output, []);
    assert.match(await readFile(graph, 'utf8'), /first/);
  } finally {
    write.mock.restore();
    await store.close();
    await rm(directory, { recursive: true, force: true });
  }
});

test('DAG CLI reports import errors, component jobs and option validation', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'airflow-dag-options-'));
  const file = join(directory, 'metadata.db');
  const store = createSqliteMetadataStore(file);
  const lines = [];
  const exitCode = process.exitCode;
  t.mock.method(console, 'log', (...args) => lines.push(args.join(' ')));
  const call = async (...args) => {
    lines.length = 0;
    await runDagCli([...args, '--database', 'sqlite:' + file, '--output', 'json']);
    return lines.length ? JSON.parse(lines.at(-1)) : undefined;
  };
  try {
    const dag = new DAG({ dagId: 'reports', schedule: '@daily', startDate: new Date('2026-01-01T00:00:00Z'),
      tasks: [task('work', () => 1)] });
    await store.saveDagDefinition(dag.toDefinition());
    const version = createHash('sha256').digest('hex');
    const archive = gzipSync('[]').toString('base64');
    await store.saveDagBundleSnapshot({ bundleName: 'reports_bundle', bundleVersion: version, archive });
    await store.saveDagImportErrors('reports_bundle', version, [
      { relativeFileloc: 'broken.mjs', message: 'Import failed', stack: 'Import failed at broken.mjs' },
    ]);
    const errors = await call('list-import-errors', '--bundle-name', 'reports_bundle');
    assert.equal(errors[0].filename, 'broken.mjs');
    assert.equal(errors[0].stack_trace, 'Import failed at broken.mjs');
    assert.equal(process.exitCode, 1);
    process.exitCode = exitCode;

    await store.heartbeatComponent({ instanceId: 'scheduler', component: 'scheduler', hostname: 'host' });
    await store.heartbeatComponent({ instanceId: 'triggerer', component: 'triggerer', hostname: 'host' });
    await store.stopComponentHeartbeat('triggerer');
    const jobs = await call('list-jobs', '--state', 'success', '--job-type', 'TriggererJob');
    assert.equal(jobs.length, 1);
    assert.equal(jobs[0].job_type, 'TriggererJob');
    assert.equal((await call('list-jobs', '--state', 'running'))[0].job_type, 'SchedulerJob');
    assert.deepEqual(await call('list-jobs', '--dag-id', 'reports'), []);

    const graph = join(directory, 'reports.dot');
    await call('show', 'reports', '--save', graph);
    assert.match(await readFile(graph, 'utf8'), /reports/);
    assert.ok((await call('show-dependencies'))[0].dot.includes('digraph'));
    assert.equal((await call('next-execution', 'reports', '--field', 'data_interval_start')).length, 1);
    assert.equal((await call('reserialize', '--dry-run'))[0].state, 'empty');

    for (const [args, expected] of [
      [['list', '--paused', '--active'], /Choose one/],
      [['list', '--columns', 'missing'], /Unknown column/],
      [['list', '--owners', 'ops,'], /comma-separated/],
      [['list', '--limit', '-1'], /non-negative/],
      [['details', 'missing'], /not found/],
      [['show-dependencies', '--bundle-name', 'missing'], /not found/],
      [['clear', 'reports'], /Choose one/],
      [['clear', 'reports', '--run-id', 'run', '--partition-key', 'day'], /Choose one/],
      [['reserialize', '--dry-run', '--wait'], /either/],
      [['reserialize', '--timeout', '1'], /requires --wait/],
      [['list-runs', 'reports', '--state', 'invalid'], /--state/],
      [['list-runs', 'reports', '--start-date', '2026-01-02', '--end-date', '2026-01-01'], /--end-date/],
      [['state', 'reports', 'missing'], /not found/],
      [['trigger', 'reports', '--conf', '['], /JSON object/],
      [['trigger', 'reports', '--conf', '[]'], /JSON object/],
      [['pause', 'missing'], /not found/],
      [['next-execution', 'reports', '--field', 'unknown'], /--field/],
      [['next-execution', 'reports', '--num-executions', '0'], /--num-executions/],
      [['list-jobs', '--state', 'invalid'], /--state/],
      [['list', '--active=true'], /does not take a value/],
      [['list', '--active', '--active'], /repeated/],
      [['list', '--tags'], /requires a value/],
    ]) await assert.rejects(call(...args), expected);
  } finally {
    process.exitCode = exitCode;
    await store.close();
    await rm(directory, { recursive: true, force: true });
  }
});
