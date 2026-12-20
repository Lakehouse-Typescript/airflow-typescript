import { bindSqlParameters } from './sql-statements.js';
import type { SqlYamlDialect } from './sql-statements.js';
import type { SqlYamlSession } from './sql-yaml-operator.js';
import { skipTask, Task } from './task.js';
import { cloneJsonValue } from './triggers.js';
import type { JsonValue } from './triggers.js';
import type { TaskContext } from './types.js';
import type { YamlDagOperator } from './yaml-dag-registry.js';

type WithSqlConnection = <T>(
  context: TaskContext,
  args: Readonly<Record<string, unknown>>,
  autocommit: boolean,
  action: (session: SqlYamlSession, dialect: SqlYamlDialect) => Promise<T>,
) => Promise<T>;

interface InsertOptions {
  readonly commitEvery: number;
  readonly replace: boolean;
  readonly batch: boolean;
  readonly fast: boolean;
  readonly autocommit: boolean;
  readonly replaceIndex: readonly string[] | null;
  readonly replaceTarget: readonly string[] | null;
}

export function createSqlYamlInsertOperator(withConnection: WithSqlConnection): YamlDagOperator {
  return {
    templateFields: [
      'table_name', 'schema', 'conn_id', 'database', 'hook_params', 'columns', 'ignored_columns',
      'rows', 'preoperator', 'postoperator', 'insert_args',
    ],
    requiredFields: ['table_name', 'conn_id'],
    create(taskId, options, settings) {
      const unknown = Object.keys(settings);
      if (unknown.length > 0) throw new TypeError('Unsupported SQL insert arguments: ' + unknown.join(', ') + '.');
      return new Task(taskId, async (context, args) => {
        if (args.rows == null || (Array.isArray(args.rows) && args.rows.length === 0)) {
          return skipTask('SQL insert has no rows.');
        }
        const rows = cloneJsonValue(args.rows, 'SQL insert rows');
        if (!Array.isArray(rows) || rows.some((row: unknown) => !Array.isArray(row) && !isRecord(row))) {
          throw new TypeError('SQL insert rows must be a list of arrays or objects.');
        }
        const table = tableParts(args.table_name, args.schema);
        const columns = nameList(args.columns, 'columns');
        const ignored = nameList(args.ignored_columns, 'ignored_columns') ?? [];
        const insert = insertOptions(args.insert_args);
        const pre = statements(args.preoperator, 'preoperator');
        const post = statements(args.postoperator, 'postoperator');
        await withConnection(context, args, insert.autocommit, async (session, dialect) => {
          const runStatements = async (queries: readonly string[]): Promise<void> => {
            if (queries.length === 0) return;
            await transaction(session, false, context.signal, async () => {
              for (const query of queries) {
                context.signal?.throwIfAborted();
                await session.execute(query, null, false);
              }
            });
          };
          await runStatements(pre);
          const quotedTable = table.map((part) => quote(part, dialect)).join('.');
          const sourceColumns = columns ?? await transaction(session, false, context.signal, async () =>
            await discoverColumns(session, dialect, table, quotedTable));
          const selected = sourceColumns.filter((column) => !ignored.includes(column));
          if (selected.length === 0) throw new TypeError('SQL insert requires at least one target column.');
          const values = (rows as readonly JsonValue[]).map((row) => rowValues(row, sourceColumns, selected));
          let conflict: readonly string[] | null = null;
          if (insert.replace && dialect === 'postgres') {
            conflict = insert.replaceIndex?.length ? insert.replaceIndex : await transaction(
              session, false, context.signal, async () => await primaryKeys(session, quotedTable),
            );
            if (conflict.length === 0) throw new TypeError('PostgreSQL replacement requires a primary key or replace_index.');
          }
          const statement = insertStatement(quotedTable, selected, dialect, insert, conflict);
          const size = insert.commitEvery || values.length;
          for (let offset = 0; offset < values.length; offset += size) {
            context.signal?.throwIfAborted();
            const batch = values.slice(offset, offset + size);
            await transaction(session, insert.autocommit, context.signal, async () => {
              if (insert.fast && dialect === 'postgres') {
                const maxRows = Math.max(1, Math.floor(60_000 / selected.length));
                for (let index = 0; index < batch.length; index += maxRows) {
                  context.signal?.throwIfAborted();
                  const page = batch.slice(index, index + maxRows);
                  const sql = statement.prefix + page.map((_, row) =>
                    '(' + selected.map((__, column) => '$' + (row * selected.length + column + 1)).join(', ') + ')',
                  ).join(', ') + statement.suffix;
                  await session.execute(sql, page.flat(), false);
                }
              } else {
                const sql = statement.prefix + '(' + selected.map((_, index) =>
                  dialect === 'postgres' ? '$' + (index + 1) : '?').join(', ') + ')' + statement.suffix;
                if ((insert.batch || insert.fast) && session.executeMany !== undefined) {
                  await session.executeMany(sql, batch, context.signal);
                } else {
                  for (const row of batch) {
                    context.signal?.throwIfAborted();
                    await session.execute(sql, row, false);
                  }
                }
              }
            });
          }
          await runStatements(post);
        });
      }, { ...options, operatorName: 'SQLInsertRowsOperator', doXcomPush: false });
    },
  };
}

async function transaction<T>(
  session: SqlYamlSession, autocommit: boolean, signal: AbortSignal | undefined, action: () => Promise<T>,
): Promise<T> {
  let active = false;
  try {
    signal?.throwIfAborted();
    if (!autocommit) { await session.begin(); active = true; }
    const result = await action();
    signal?.throwIfAborted();
    if (active) { await session.commit(); active = false; }
    return result;
  } catch (error) {
    if (active) {
      try { await session.rollback(); } catch { /* Preserve the original error. */ }
    }
    throw error;
  }
}

async function discoverColumns(
  session: SqlYamlSession, dialect: SqlYamlDialect, table: readonly string[], quotedTable: string,
): Promise<readonly string[]> {
  const name = table.at(-1)!;
  const schema = table.length === 2 ? table[0]! : null;
  if (dialect === 'postgres') {
    return await metadataNames(session, dialect,
      'SELECT attname FROM pg_catalog.pg_attribute WHERE attrelid = to_regclass(%s)' +
      ' AND attnum > 0 AND NOT attisdropped ORDER BY attnum', [quotedTable]);
  }
  if (dialect === 'mysql') {
    return await metadataNames(session, dialect,
      'SELECT COLUMN_NAME FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = COALESCE(%s, DATABASE())' +
      ' AND TABLE_NAME = %s ORDER BY ORDINAL_POSITION', [schema, name]);
  }
  return await metadataNames(session, dialect,
    'SELECT name FROM pragma_table_xinfo(%s' + (schema === null ? '' : ', %s') + ')' +
    ' WHERE hidden = 0 ORDER BY cid', schema === null ? [name] : [name, schema]);
}

async function primaryKeys(session: SqlYamlSession, quotedTable: string): Promise<readonly string[]> {
  return await metadataNames(session, 'postgres',
    'SELECT a.attname FROM pg_catalog.pg_index i' +
    ' JOIN LATERAL unnest(i.indkey) WITH ORDINALITY AS k(attnum, ord) ON true' +
    ' JOIN pg_catalog.pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = k.attnum' +
    ' WHERE i.indrelid = to_regclass(%s) AND i.indisprimary AND k.ord <= i.indnkeyatts ORDER BY k.ord', [quotedTable]);
}

async function metadataNames(
  session: SqlYamlSession, dialect: SqlYamlDialect, sql: string, parameters: readonly JsonValue[],
): Promise<readonly string[]> {
  const query = bindSqlParameters(sql, parameters, dialect);
  const result = await session.execute(query.sql, query.parameters, true);
  if (!Array.isArray(result) || result.some((row: unknown) =>
    !Array.isArray(row) || typeof row[0] !== 'string' || row[0].length === 0)) {
    throw new TypeError('SQL column metadata must contain name rows.');
  }
  const names = result.map((row: unknown[]) => row[0] as string);
  if (new Set(names).size !== names.length) throw new TypeError('SQL column metadata contains duplicate names.');
  return names;
}

function insertStatement(
  table: string, columns: readonly string[], dialect: SqlYamlDialect, options: InsertOptions,
  conflict: readonly string[] | null,
): { readonly prefix: string; readonly suffix: string } {
  const verb = options.replace && dialect === 'mysql' ? 'REPLACE INTO'
    : options.replace && dialect === 'sqlite' ? 'INSERT OR REPLACE INTO' : 'INSERT INTO';
  const prefix = verb + ' ' + table + ' (' + columns.map((column) => quote(column, dialect)).join(', ') + ') VALUES ';
  if (conflict === null) return { prefix, suffix: '' };
  const targets = options.replaceTarget ?? columns.filter((column) => !conflict.includes(column));
  const suffix = ' ON CONFLICT (' + conflict.map((column) => quote(column, dialect)).join(', ') + ')' +
    (targets.length === 0 ? ' DO NOTHING' : ' DO UPDATE SET ' + targets.map((column) => {
      const name = quote(column, dialect);
      return name + ' = EXCLUDED.' + name;
    }).join(', '));
  return { prefix, suffix };
}

function rowValues(row: JsonValue, columns: readonly string[], selected: readonly string[]): readonly JsonValue[] {
  if (Array.isArray(row)) {
    const values = row as readonly JsonValue[];
    if (values.length === selected.length) return values.map(insertCell);
    if (values.length !== columns.length) throw new TypeError('SQL insert row width must match the target columns.');
    return columns.flatMap((column, index) => selected.includes(column) ? [insertCell(values[index]!)] : []);
  }
  if (!isRecord(row)) throw new TypeError('SQL insert rows must be arrays or objects.');
  return selected.map((column) => {
    if (!Object.hasOwn(row, column)) throw new TypeError('SQL insert row is missing column "' + column + '".');
    return insertCell(row[column] as JsonValue);
  });
}

function insertCell(value: JsonValue): JsonValue {
  return value !== null && typeof value === 'object' ? JSON.stringify(value) : value;
}

function tableParts(table: unknown, schema: unknown): readonly string[] {
  const name = identifier(table, 'table_name');
  const parts = name.split('.');
  if (parts.length > 2 || parts.some((part) => part.trim().length === 0) || (schema != null && parts.length > 1)) {
    throw new TypeError('Use a table name with one optional schema.');
  }
  return schema == null ? parts : [identifier(schema, 'schema'), ...parts];
}

function quote(name: string, dialect: SqlYamlDialect): string {
  const delimiter = dialect === 'mysql' ? '\x60' : '"';
  return delimiter + name.replaceAll(delimiter, delimiter + delimiter) + delimiter;
}

function identifier(value: unknown, name: string): string {
  if (typeof value !== 'string' || value.trim().length === 0 || value.includes('\0')) {
    throw new TypeError(name + ' must be a non-empty identifier.');
  }
  return value;
}

function nameList(value: unknown, name: string, allowString = false): readonly string[] | null {
  if (value == null) return null;
  const list = allowString && typeof value === 'string' ? [value] : value;
  if (!Array.isArray(list)) throw new TypeError(name + ' must be a list of identifiers.');
  const names = list.map((item: unknown) => identifier(item, name));
  if (new Set(names).size !== names.length) throw new TypeError(name + ' must contain unique identifiers.');
  return names.length === 0 ? null : names;
}

function statements(value: unknown, name: string): readonly string[] {
  if (value == null || value === '') return [];
  const list = typeof value === 'string' ? [value] : value;
  if (!Array.isArray(list) || list.some((item: unknown) => typeof item !== 'string' || item.trim().length === 0)) {
    throw new TypeError(name + ' must be a SQL string or list of SQL strings.');
  }
  return list as string[];
}

function insertOptions(value: unknown): InsertOptions {
  const options = value == null ? {} : value;
  if (!isRecord(options)) throw new TypeError('insert_args must be a mapping.');
  const allowed = ['commit_every', 'replace', 'executemany', 'fast_executemany', 'autocommit', 'replace_index', 'replace_target'];
  const unknown = Object.keys(options).filter((key) => !allowed.includes(key));
  if (unknown.length > 0) throw new TypeError('Unsupported insert_args: ' + unknown.join(', ') + '.');
  const commitEvery = options.commit_every ?? 1000;
  if (typeof commitEvery !== 'number' || !Number.isSafeInteger(commitEvery) || commitEvery < 0) {
    throw new TypeError('commit_every must be a non-negative integer.');
  }
  const boolean = (name: string): boolean => {
    const setting = options[name] ?? false;
    if (typeof setting !== 'boolean') throw new TypeError(name + ' must be a boolean.');
    return setting;
  };
  const replaceTarget = options.replace_target;
  return {
    commitEvery, replace: boolean('replace'), batch: boolean('executemany'), fast: boolean('fast_executemany'),
    autocommit: boolean('autocommit'), replaceIndex: nameList(options.replace_index, 'replace_index', true),
    replaceTarget: Array.isArray(replaceTarget) && replaceTarget.length === 0
      ? [] : nameList(replaceTarget, 'replace_target', true),
  };
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === 'object' && !Array.isArray(value);
}
