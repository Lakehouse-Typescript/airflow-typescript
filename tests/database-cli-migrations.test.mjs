import assert from 'node:assert/strict';
import { mkdir, mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import Database from 'better-sqlite3';
import { runDatabaseCli } from '../dist/database-cli.js';

test('database CLI reports pending and incompatible migrations and records verbose progress', async (t) => {
  const directory = await mkdtemp(join(tmpdir(), 'airflow-migration-cli-'));
  const file = join(directory, 'metadata.db');
  const database = 'sqlite:' + file;
  const previousExitCode = process.exitCode;
  const messages = [];
  t.mock.method(console, 'log', (...args) => messages.push(args.join(' ')));
  t.mock.method(console, 'error', (...args) => messages.push(args.join(' ')));
  const run = (...args) => runDatabaseCli([...args, '--database', database]);
  try {
    new Database(file).close();
    await run('check-migrations', '--migration-wait-timeout', '0', '--output', 'plain');
    assert.equal(process.exitCode, 1);
    assert.ok(messages.some((message) => message.startsWith('pending\t')));
    assert.ok(messages.some((message) => message.endsWith('\tpending')));
    process.exitCode = previousExitCode;
    messages.length = 0;
    await run('migrate', '--verbose', '--output', 'plain');
    assert.ok(messages.some((message) => /Pending migrations: [1-9]/.test(message)));
    assert.ok(messages.some((message) => message.startsWith('current\t')));
    const db = new Database(file);
    try { db.prepare('insert into kysely_migration (name, timestamp) values (?, ?)')
      .run('future_migration', '2030-01-01T00:00:00Z'); } finally { db.close(); }
    messages.length = 0;
    await run('check-migrations', '--migration-wait-timeout', '0', '--output', 'plain');
    assert.equal(process.exitCode, 1);
    assert.ok(messages.some((message) => message.startsWith('incompatible\t')));
    assert.ok(messages.some((message) => message === 'future_migration\tunexpected'));
    messages.length = 0;
    await assert.rejects(runDatabaseCli(['check', '--retry', '1', '--retry-delay', '0', '--verbose',
      '--database', 'sqlite:' + join(directory, 'missing', 'db')]), /Could not check/);
    assert.ok(messages.some((message) => message.includes('Retrying')));
  } finally {
    process.exitCode = previousExitCode;
    await rm(directory, { recursive: true, force: true });
  }
});

for (const unavailable of [false, true]) {
  test(`database migration checks recover from ${unavailable ? 'an unavailable database' : 'pending migrations'}`, { timeout: 20_000 }, async (t) => {
    const directory = await mkdtemp(join(tmpdir(), 'airflow-migration-wait-'));
    const parent = unavailable ? join(directory, 'missing') : directory;
    const file = join(parent, 'metadata.db');
    const database = 'sqlite:' + file;
    const messages = [];
    const previousExitCode = process.exitCode;
    let observed;
    const waiting = new Promise((resolve) => { observed = resolve; });
    t.mock.method(console, 'error', (message) => {
      messages.push(message);
      if (String(message).startsWith('Waiting for ')) observed();
    });
    t.mock.method(console, 'log', (message) => messages.push(message));
    try {
      if (!unavailable) await writeFile(file, '');
      const check = runDatabaseCli(['check-migrations', '--database', database, '--migration-wait-timeout', '15', '--verbose', '--output', 'json']);
      await Promise.race([waiting, check.then(() => { throw new Error('Check finished before waiting.'); })]);
      if (unavailable) await mkdir(parent);
      await runDatabaseCli(['migrate', '--database', database, '--output', 'json']);
      await check;
      assert.ok(messages.some((message) => String(message).startsWith(unavailable ? 'Waiting for the metadata database' : 'Waiting for migrations.')));
      assert.equal(JSON.parse(messages.at(-1)).state, 'current');
      assert.equal(process.exitCode, previousExitCode);
    } finally {
      process.exitCode = previousExitCode;
      await rm(directory, { recursive: true, force: true });
    }
  });
}
