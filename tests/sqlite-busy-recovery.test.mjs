import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import test from 'node:test';
import Database from 'better-sqlite3';
import { CompiledQuery, Kysely } from 'kysely';
import { RetryingSqliteDialect } from '../dist/storage/sqlite-dialect.js';

test('SQLite retries busy reads and writes without blocking the event loop', { timeout: 10_000 }, async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airflow-sqlite-busy-'));
  const filename = join(directory, 'metadata.db');
  const database = new Database(filename, { timeout: 0 });
  const blocker = new Database(filename, { timeout: 0 });
  const controller = new AbortController();
  const dialect = new RetryingSqliteDialect({ database, signal: controller.signal });
  const db = new Kysely({ dialect });
  const query = (sql) => db.executeQuery(CompiledQuery.raw(sql));
  let unlock, release;
  try {
    await query('create table items (id integer primary key)');
    await query('insert into items values (1), (2)');
    blocker.exec('begin exclusive');
    unlock = delay(40).then(() => blocker.exec('commit'));
    const rows = [];
    await dialect.visitRows(CompiledQuery.raw('select id from items order by id'), (row) => rows.push(row.id));
    await unlock;
    assert.deepEqual(rows, [1, 2]);

    blocker.exec('begin immediate');
    release = delay(40).then(() => blocker.exec('commit'));
    await db.transaction().execute(async (transaction) => {
      await transaction.executeQuery(CompiledQuery.raw('insert into items values (3)'));
    });
    await release;
    assert.equal((await query('select count(*) as count from items')).rows[0].count, 3);

    const failure = Object.assign(new Error('Visitor failed'), { code: 'SQLITE_BUSY' });
    let visits = 0;
    await assert.rejects(dialect.visitRows(CompiledQuery.raw('select id from items'), () => {
      visits++;
      throw failure;
    }), (error) => error === failure);
    assert.equal(visits, 1);
    await assert.rejects(dialect.visitRows(CompiledQuery.raw('select missing from items'), () => {}), /no such column/);

    blocker.exec('begin exclusive');
    const cancelled = dialect.visitRows(CompiledQuery.raw('select id from items'), () => assert.fail('Unexpected row'));
    controller.abort(new Error('Stop reading'));
    await assert.rejects(cancelled, (error) => error.name === 'AbortError' || error.message === 'Stop reading');
    await assert.rejects(query('select id from items'), /Stop reading/);
    blocker.exec('rollback');
  } finally {
    await Promise.allSettled([unlock, release]);
    if (blocker.inTransaction) blocker.exec('rollback');
    blocker.close();
    await db.destroy();
    await rm(directory, { recursive: true, force: true });
  }
});
