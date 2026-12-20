import { sql } from 'kysely';
import { metadataMigrationProvider } from './migrations.js';
import type { MetadataStore } from './metadata-store.js';

export interface MetadataMigrationStatus {
  readonly state: 'current' | 'pending' | 'incompatible';
  readonly applied: readonly string[];
  readonly pending: readonly string[];
  readonly unexpected: readonly string[];
  readonly problem: string | null;
}

export async function getMetadataMigrationStatus(store: MetadataStore): Promise<MetadataMigrationStatus> {
  const expected = Object.keys(await metadataMigrationProvider.getMigrations()).sort();
  let schema: string | null = null;
  if (store.databaseDialect === 'postgresql') {
    const result = await sql<{ schema: string | null }>`select current_schema() as schema`.execute(store.db);
    schema = result.rows[0]?.schema ?? null;
    if (schema === null) throw new Error('PostgreSQL metadata requires a current schema.');
  }
  const exists = schema === null
    ? await sql<{ present: number }>`select exists (select 1 from sqlite_master
        where type = 'table' and name = 'kysely_migration') as present`.execute(store.db)
    : await sql<{ present: boolean }>`select exists (select 1 from information_schema.tables
        where table_schema = ${schema} and table_name = 'kysely_migration') as present`.execute(store.db);
  const table = schema === null ? sql.id('kysely_migration') : sql.id(schema, 'kysely_migration');
  const rows = exists.rows[0]?.present
    ? (await sql<{ name: string; timestamp: string }>`select name, timestamp from ${table}`.execute(store.db)).rows
    : [];
  const expectedSet = new Set(expected);
  const appliedSet = new Set(rows.map((row) => row.name));
  const pending = expected.filter((name) => !appliedSet.has(name));
  const unexpected = rows.filter((row) => !expectedSet.has(row.name)).map((row) => row.name).sort();
  const invalidTime = rows.find((row) => !Number.isFinite(Date.parse(row.timestamp)));
  const applied = [...rows].sort((left, right) => Date.parse(left.timestamp) - Date.parse(right.timestamp) ||
    left.name.localeCompare(right.name)).map((row) => row.name);
  const problem = invalidTime !== undefined ? 'A stored migration has an invalid timestamp.'
    : unexpected.length > 0 ? 'The database contains migrations unknown to this version.'
    : applied.some((name, index) => name !== expected[index]) ? 'The stored migrations are out of order.' : null;
  return Object.freeze({ state: problem !== null ? 'incompatible' : pending.length > 0 ? 'pending' : 'current',
    applied: Object.freeze(applied), pending: Object.freeze(pending), unexpected: Object.freeze(unexpected), problem });
}
