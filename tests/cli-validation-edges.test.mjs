import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { promisify } from 'node:util';
import { asset, createSqliteMetadataStore, DAG, registerTimetable, task } from '../dist/index.js';
import { runAssetCli } from '../dist/asset-cli.js';
import { runBackfillCli } from '../dist/backfill-cli.js';
import { runCatalogCli } from '../dist/catalog-cli.js';
import { runDagCli } from '../dist/dag-cli.js';

test('run rejects unexpected positional arguments before loading a DAG', async () => {
  const execute = promisify(execFile);
  await assert.rejects(execute(process.execPath, [new URL('../dist/cli.js', import.meta.url).pathname,
    'run', 'example.mjs', 'unexpected']), (error) => {
    assert.equal(error.code, 1);
    assert.match(error.stderr, /Unexpected argument "unexpected"/);
    return true;
  });
});

test('asset materialization and backfill commands validate configuration inputs', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airflow-cli-validation-'));
  const path = join(directory, 'metadata.db');
  const database = 'sqlite:' + path;
  const store = createSqliteMetadataStore(path);
  const output = asset('test://cli-validation');
  try {
    const dag = new DAG({ dagId: 'producer', isPausedUponCreation: false,
      tasks: [task('publish', () => 1, { outlets: [output] })] });
    await store.saveDagDefinition(dag.toDefinition());
    const materialize = (conf) => runAssetCli(['materialize', '--uri', output.uri, '--database', database, '--conf', conf]);
    await assert.rejects(materialize('{'), /--conf must contain a JSON object/);
    await assert.rejects(materialize('[]'), /configuration must be a JSON object/);
    assert.deepEqual(await store.listDagRuns(dag.dagId), []);

    await assert.rejects(runBackfillCli(['create', '--dag-id', dag.dagId, '--from-date', '2026-01-01',
      '--to-date', '2026-01-02', '--dag-run-conf', '{}', '--dag-run-conf-file', 'config.json']),
    /Choose --dag-run-conf or --dag-run-conf-file/);
    await assert.rejects(runBackfillCli(['list-runs', '1', '--order-by', 'unknown']),
      /--order-by must be sort_ordinal/);
    await assert.rejects(runCatalogCli('config', ['list', '--database', database]), /does not use/);
  } finally {
    await store.close();
    await rm(directory, { recursive: true, force: true });
  }
});

test('next-execution reports a timetable that stops advancing', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airflow-cli-timetable-'));
  const path = join(directory, 'metadata.db');
  const store = createSqliteMetadataStore(path);
  const day = new Date('2026-01-01T00:00:00Z');
  const timetable = {
    timetableType: 'example.cli-stalled.v1',
    description: 'Stalled',
    periodic: true,
    serialize: () => ({}),
    nextRunInfo: () => ({ logicalDate: day, runAfter: day, dataInterval: { start: day, end: day } }),
  };
  registerTimetable(timetable.timetableType, () => timetable);
  try {
    const dag = new DAG({ dagId: 'stalled_cli', schedule: timetable, startDate: day, tasks: [task('work', () => 1)] });
    await store.saveDagDefinition(dag.toDefinition());
    await assert.rejects(runDagCli(['next-execution', dag.dagId, '--database', 'sqlite:' + path,
      '--num-executions', '2']), /did not advance/);
  } finally {
    await store.close();
    await rm(directory, { recursive: true, force: true });
  }
});

test('scheduler rejects a DAG source that is neither a file nor a directory', {
  skip: process.platform === 'win32',
}, async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airflow-cli-source-'));
  const pipe = join(directory, 'source.pipe');
  const execute = promisify(execFile);
  try {
    await execute('mkfifo', [pipe]);
    await assert.rejects(execute(process.execPath, [new URL('../dist/cli.js', import.meta.url).pathname,
      'scheduler', pipe]), (error) => {
      assert.equal(error.code, 1);
      assert.match(error.stderr, /DAG source path must be a file or directory/);
      return true;
    });
  } finally { await rm(directory, { recursive: true, force: true }); }
});

test('CLI reports CommonJS DAG modules that export a non-object', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airflow-cli-module-'));
  const module = join(directory, 'dag.cjs');
  const execute = promisify(execFile);
  try {
    for (const value of ['null', '42']) {
      await writeFile(module, 'module.exports = ' + value + ';');
      await assert.rejects(execute(process.execPath, [new URL('../dist/cli.js', import.meta.url).pathname,
        'run', module]), (error) => {
        assert.equal(error.code, 1);
        assert.match(error.stderr, /did not export a module object/);
        return true;
      });
    }
  } finally { await rm(directory, { recursive: true, force: true }); }
});
