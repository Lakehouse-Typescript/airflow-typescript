import assert from 'node:assert/strict';
import test from 'node:test';
import { sql } from 'kysely';
import { createSqliteMetadataStore } from '../dist/index.js';

test('SQLite preserves the original error after an automatic rollback', async () => {
  const store = createSqliteMetadataStore(':memory:');
  try {
    await sql`create table rollback_check (id integer primary key)`.execute(store.db);
    await sql`insert into rollback_check values (1)`.execute(store.db);
    await assert.rejects(store.db.transaction().execute(async (transaction) => {
      await sql`insert into rollback_check values (2)`.execute(transaction);
      await sql`insert or rollback into rollback_check values (1)`.execute(transaction);
    }), (error) => error.code === 'SQLITE_CONSTRAINT_PRIMARYKEY');
    const rows = await sql`select id from rollback_check order by id`.execute(store.db);
    assert.deepEqual(rows.rows, [{ id: 1 }]);
    await store.db.transaction().execute(async (transaction) => {
      await sql`insert into rollback_check values (3)`.execute(transaction);
    });
    const committed = await sql`select id from rollback_check order by id`.execute(store.db);
    assert.deepEqual(committed.rows, [{ id: 1 }, { id: 3 }]);
  } finally {
    await store.close();
  }
});
