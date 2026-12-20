import assert from 'node:assert/strict';
import test from 'node:test';
import { runAdminCli } from '../dist/admin-cli.js';
import { runBackfillCli } from '../dist/backfill-cli.js';
import { runConnectionCli } from '../dist/connection-cli.js';
import { runDatabaseCli } from '../dist/database-cli.js';
import { runDagCli } from '../dist/dag-cli.js';
import { runTaskCli } from '../dist/task-cli.js';

test('individual commands display their usage before opening a database', async (t) => {
  const output = [];
  t.mock.method(console, 'log', (...args) => output.push(args.join(' ')));
  const commands = [
    [runDagCli, 'list'], [runDagCli, 'show'], [runTaskCli, 'clear'], [runConnectionCli, 'list'],
    [runBackfillCli, 'create'], [runBackfillCli, 'list'],
    [runDatabaseCli, 'check'], ...['pools', 'variables', 'teams'].map((kind) =>
      [(args) => runAdminCli(kind, args), 'list']),
  ];
  for (const [run, command] of commands) {
    const count = output.length;
    await run([command, '--help']);
    assert.equal(output.length, count + (run === runBackfillCli && command === 'create' ? 2 : 1));
    assert.match(output[count], /^Usage: airflow-ts /);
    if (run === runBackfillCli && command === 'create') assert.match(output.at(-1), /--dry-run/);
  }
});

test('backfill help lists available commands without opening a database', async (t) => {
  const output = [];
  t.mock.method(console, 'log', (...args) => output.push(args.join(' ')));
  await runBackfillCli(['--help']);
  assert.match(output[0], /backfill <command>/);
  for (const command of ['create', 'list', 'get', 'list-runs', 'pause', 'unpause', 'cancel']) {
    assert.ok(output.some((line) => line.startsWith('  airflow-ts backfill ' + command)));
  }
  assert.match(output.at(-1), /--database URL/);
});
