import Database from 'better-sqlite3';
import { getClient } from 'airflow-typescript';
import type { ConnectionProvider, ConnectionResult, ConnectionTestProvider, JsonValue, SqlYamlAdapter } from 'airflow-typescript';

const DEFAULT_SQLITE_CONN_ID = 'sqlite_default';
const MAX_TIMEOUT_MS = 2_147_483_647;

export type SqliteValue = string | number | bigint | Buffer | null;
export type SqliteParameters = readonly SqliteValue[] | Readonly<Record<string, SqliteValue>>;
export type SqliteConnection = Database.Database;
export type SqliteRunResult = Database.RunResult;

export interface SqliteHookOptions {
  readonly sqliteConnId?: string;
  readonly database?: string;
  readonly connectionTimeoutMs?: number;
}

export const sqliteConnectionTestProvider: ConnectionTestProvider = Object.freeze({
  connectionTypes: Object.freeze(['sqlite']),
  testConnection(connection: ConnectionResult, options?: { readonly signal?: AbortSignal }): string {
    if (options?.signal?.aborted) {
      throw new Error('SQLite connection test aborted.');
    }
    const database = openDatabase(connection, 0, true);
    try {
      database.prepare('select 1').get();
      return 'SQLite connection test succeeded.';
    } finally {
      database.close();
    }
  },
});

export const sqliteConnectionProvider: ConnectionProvider = Object.freeze({
  name: 'sqlite',
  airflowProvider: Object.freeze({
    packageName: 'airflow-typescript-provider-sqlite',
    name: 'SQLite',
    description: 'SQLite hook for airflow-typescript.',
    version: '0.2.0',
    documentationUrl: null,
  }),
  defaultConnections: Object.freeze([
    Object.freeze({ connectionId: DEFAULT_SQLITE_CONN_ID, connType: 'sqlite' }),
  ]),
  connectionTestProvider: sqliteConnectionTestProvider,
});

export class SqliteHook {
  readonly sqliteConnId: string;
  readonly database: string | null;
  readonly connectionTimeoutMs: number | null;

  constructor(options: SqliteHookOptions = {}) {
    const sqliteConnId = options.sqliteConnId ?? DEFAULT_SQLITE_CONN_ID;
    if (typeof sqliteConnId !== 'string' || sqliteConnId.trim().length === 0 || sqliteConnId.length > 250) {
      throw new TypeError('SQLite connection ID must contain 1 through 250 characters.');
    }
    if (options.database !== undefined && (typeof options.database !== 'string' || options.database.trim().length === 0)) {
      throw new TypeError('SQLite database must be a non-empty string.');
    }
    this.sqliteConnId = sqliteConnId;
    this.database = options.database ?? null;
    this.connectionTimeoutMs = options.connectionTimeoutMs === undefined
      ? null : validateTimeout(options.connectionTimeoutMs);
    Object.freeze(this);
  }

  async getConnection(resolved?: ConnectionResult): Promise<SqliteConnection> {
    if (resolved !== undefined && resolved.id !== this.sqliteConnId) {
      throw new TypeError('Resolved SQLite connection ID does not match the hook.');
    }
    const connection = resolved ?? await getClient().getConnectionOrThrow(this.sqliteConnId);
    return openDatabase(connection, this.connectionTimeoutMs, false, this.database);
  }

  async withConnection<T>(action: (connection: SqliteConnection) => T | Promise<T>, resolved?: ConnectionResult): Promise<T> {
    if (typeof action !== 'function') {
      throw new TypeError('SQLite connection action must be a function.');
    }
    const connection = await this.getConnection(resolved);
    let actionFailed = false;
    try {
      return await action(connection);
    } catch (error) {
      actionFailed = true;
      throw error;
    } finally {
      try {
        if (connection.open) connection.close();
      } catch (error) {
        if (!actionFailed) throw error;
      }
    }
  }

  async run(sql: string, parameters: SqliteParameters = []): Promise<SqliteRunResult> {
    validateQuery(sql, parameters);
    return await this.withConnection((connection) => {
      const statement = connection.prepare(sql);
      if (statement.reader) throw new TypeError('SQLite query returns rows; use getRecords or getFirst.');
      return statement.run(...bindParameters(parameters));
    });
  }

  async getRecords<Row = Record<string, unknown>>(sql: string, parameters: SqliteParameters = []): Promise<readonly Row[]> {
    validateQuery(sql, parameters);
    return await this.withConnection((connection) =>
      connection.prepare<unknown[], Row>(sql).all(...bindParameters(parameters)));
  }

  async getFirst<Row = Record<string, unknown>>(sql: string, parameters: SqliteParameters = []): Promise<Row | null> {
    validateQuery(sql, parameters);
    return await this.withConnection((connection) =>
      connection.prepare<unknown[], Row>(sql).get(...bindParameters(parameters)) ?? null);
  }
}

export const sqliteSqlYamlAdapter: SqlYamlAdapter = Object.freeze<SqlYamlAdapter>({
  connectionTypes: Object.freeze(['sqlite']),
  dialect: 'sqlite',
  async withConnection(options, action) {
    const hook = new SqliteHook({
      sqliteConnId: options.connectionId,
      ...(options.database === null ? {} : { database: options.database }),
    });
    return await hook.withConnection(async (connection) => await action({
      begin() { connection.exec('BEGIN'); },
      commit() { if (connection.inTransaction) connection.exec('COMMIT'); },
      rollback() { if (connection.inTransaction) connection.exec('ROLLBACK'); },
      execute(sql, parameters, fetch) {
        const statement = connection.prepare<unknown[], unknown>(sql);
        const bound = sqliteYamlBindings(parameters);
        if (!statement.reader) { statement.run(...bound); return null; }
        statement.raw(true).safeIntegers(true);
        if (fetch) return statement.all(...bound);
        for (const _row of statement.iterate(...bound)) { /* Drain rows without retaining them. */ }
        return null;
      },
      executeMany(sql, rows, signal) {
        const statement = connection.prepare<unknown[], unknown>(sql);
        if (statement.reader) throw new TypeError('SQLite batch statements must write rows.');
        for (const parameters of rows) {
          signal?.throwIfAborted();
          statement.run(...sqliteYamlBindings(parameters));
        }
      },
      firstCell(sql, parameters) {
        const statement = connection.prepare<unknown[], unknown>(sql);
        const bound = sqliteYamlBindings(parameters);
        if (!statement.reader) { statement.run(...bound); return { found: false }; }
        const row = statement.raw(true).safeIntegers(true).get(...bound) as unknown[] | undefined;
        return row === undefined ? { found: false } : { found: true, value: row[0] };
      },
      firstRow(sql, parameters) {
        const statement = connection.prepare<unknown[], unknown>(sql);
        const bound = sqliteYamlBindings(parameters);
        if (!statement.reader) { statement.run(...bound); return null; }
        const row = statement.raw(true).safeIntegers(true).get(...bound) as unknown[] | undefined;
        return row === undefined ? null : row.map((value) => ({ value }));
      },
    }), options.connection);
  },
});

function sqliteYamlBindings(parameters: import('airflow-typescript').SqlYamlParameters): unknown[] {
  return parameters === null ? [] : Array.isArray(parameters)
    ? parameters.map(sqliteYamlValue) : [Object.fromEntries(
      Object.entries(parameters).map(([key, value]) => [key, sqliteYamlValue(value as JsonValue)]),
    )];
}

function sqliteYamlValue(value: JsonValue): SqliteValue {
  if (typeof value === 'boolean') return Number(value);
  if (value === null || typeof value === 'string' || typeof value === 'number') return value;
  throw new TypeError('SQLite SQL parameters must contain scalar values.');
}

function openDatabase(
  connection: ConnectionResult, timeout: number | null, testing = false, database: string | null = null,
): SqliteConnection {
  if (connection.type.toLowerCase() !== 'sqlite') {
    throw new TypeError(`Connection "${connection.id}" has type "${connection.type}"; a SQLite connection is required.`);
  }
  const extra = connection.extra ?? {};
  const mode = extra.mode ?? 'rwc';
  if (typeof mode !== 'string' || !['ro', 'rw', 'rwc', 'memory'].includes(mode)) {
    throw new TypeError('SQLite connection mode must be ro, rw, rwc, or memory.');
  }
  const filename = database ?? connection.host ?? connection.schema ?? ':memory:';
  if (mode === 'memory' && filename !== ':memory:') {
    throw new TypeError('SQLite memory mode requires an empty host or :memory:.');
  }
  const configuredTimeout = extra.timeout === undefined || extra.timeout === null
    ? undefined : parseTimeout(extra.timeout);
  const busyTimeout = timeout ?? configuredTimeout;
  const memory = filename === ':memory:';
  if (memory && (mode === 'ro' || mode === 'rw')) {
    throw new TypeError('SQLite read-only and existing-file modes require a database file.');
  }
  return new Database(filename, {
    readonly: mode === 'ro',
    fileMustExist: !memory && (testing || mode === 'ro' || mode === 'rw'),
    ...(busyTimeout === undefined ? {} : { timeout: busyTimeout }),
  });
}

function parseTimeout(value: unknown): number {
  if (typeof value === 'string' && /^\d+$/u.test(value)) return validateTimeout(Number(value));
  if (typeof value === 'number') return validateTimeout(value);
  throw new TypeError('SQLite connection timeout must be an integer in milliseconds.');
}

function validateTimeout(value: number): number {
  if (!Number.isSafeInteger(value) || value < 0 || value > MAX_TIMEOUT_MS) {
    throw new RangeError('SQLite connection timeout must be an integer between 0 and 2147483647 milliseconds.');
  }
  return value;
}

function validateQuery(sql: string, parameters: SqliteParameters): void {
  if (typeof sql !== 'string' || sql.trim().length === 0) {
    throw new TypeError('SQLite query must contain SQL.');
  }
  if (typeof parameters !== 'object' || parameters === null || Buffer.isBuffer(parameters)) {
    throw new TypeError('SQLite query parameters must be an array or an object.');
  }
}

function bindParameters(parameters: SqliteParameters): unknown[] {
  return Array.isArray(parameters) ? [...parameters] : [parameters];
}
