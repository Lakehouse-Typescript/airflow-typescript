import assert from 'node:assert/strict';
import { getEventListeners } from 'node:events';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import { sql } from 'kysely';
import { createMetadataInspectionStore, createMetadataStore, createPostgresMetadataStore } from '../dist/storage/metadata-store.js';
import { getMetadataMigrationStatus } from '../dist/storage/migration-status.js';

test('metadata inspection opens existing SQLite files read-only and respects cancellation', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'airflow-inspection-'));
  const filename = join(directory, 'metadata.db');
  const writer = createMetadataStore('sqlite:' + filename);
  const controller = new AbortController();
  let reader;
  try {
    await writer.initialize();
    await writer.close();
    reader = createMetadataInspectionStore('sqlite:///' + filename, { signal: controller.signal, timeoutMs: 1000 });
    assert.equal(reader.databaseDialect, 'sqlite');
    assert.equal((await getMetadataMigrationStatus(reader)).state, 'current');
    assert.equal((await sql`select 1 as healthy`.execute(reader.db)).rows[0].healthy, 1);
    await assert.rejects(sql`create table unexpected (id integer)`.execute(reader.db), /readonly|read.only/i);
    controller.abort(new Error('Inspection cancelled'));
    await assert.rejects(sql`select 1`.execute(reader.db), /Inspection cancelled/);
    assert.throws(() => createMetadataInspectionStore('sqlite:' + join(directory, 'missing.db')), /unable to open database file/i);
    assert.throws(() => createMetadataStore('sqlite:'), /filename must not be empty/);
    assert.throws(() => createMetadataStore('mysql://example'), /Database URL must use/);
    assert.throws(() => createPostgresMetadataStore('  '), /connection string must not be empty/);
    const memory = createMetadataInspectionStore('sqlite://');
    try { assert.equal((await sql`select 1 as healthy`.execute(memory.db)).rows[0].healthy, 1); }
    finally { await memory.close(); }
  } finally {
    await reader?.close();
    await writer.close();
    await rm(directory, { recursive: true, force: true });
  }
});

test('postgres inspection releases abort listeners when its connection closes', {
  skip: !process.env.AIRFLOW_TEST_POSTGRES_URL,
}, async () => {
  const controller = new AbortController();
  const reader = createMetadataInspectionStore(process.env.AIRFLOW_TEST_POSTGRES_URL,
    { signal: controller.signal, timeoutMs: 2000 });
  try {
    assert.equal(reader.databaseDialect, 'postgresql');
    assert.equal((await sql`select 1 as healthy`.execute(reader.db)).rows[0].healthy, 1);
    assert.equal(getEventListeners(controller.signal, 'abort').length, 1);
    const status = await getMetadataMigrationStatus(reader);
    assert.ok(status.applied.length + status.pending.length > 0);
    await sql`select set_config('search_path', '', false)`.execute(reader.db);
    await assert.rejects(getMetadataMigrationStatus(reader), /requires a current schema/);
  } finally { await reader.close(); }
  const deadline = Date.now() + 2000;
  while (getEventListeners(controller.signal, 'abort').length > 0 && Date.now() < deadline) await delay(10);
  assert.equal(getEventListeners(controller.signal, 'abort').length, 0);
});

test('postgres inspection cancels pending queries and handles an already cancelled signal', {
  skip: !process.env.AIRFLOW_TEST_POSTGRES_URL, timeout: 10_000,
}, async () => {
  for (const alreadyCancelled of [false, true]) {
    const controller = new AbortController();
    if (alreadyCancelled) controller.abort();
    const reader = createMetadataInspectionStore(process.env.AIRFLOW_TEST_POSTGRES_URL,
      { signal: controller.signal, timeoutMs: 2000 });
    let timer;
    try {
      if (!alreadyCancelled) {
        assert.equal((await sql`select 1 as healthy`.execute(reader.db)).rows[0].healthy, 1);
        timer = setTimeout(() => controller.abort(), 30);
      }
      await assert.rejects(sql`select pg_sleep(3)`.execute(reader.db));
      assert.equal(controller.signal.aborted, true);
    } finally {
      clearTimeout(timer);
      await reader.close();
    }
  }
});
