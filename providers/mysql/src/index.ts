import { createConnection } from 'mysql2/promise';
import type {
  Connection,
  ConnectionOptions,
  ExecuteValues,
  QueryResult,
  RowDataPacket,
} from 'mysql2/promise';
import { getClient } from 'airflow-typescript';
import type {
  ConnectionProvider,
  ConnectionResult,
  ConnectionTestProvider,
  SqlYamlAdapter,
  SqlYamlParameters,
} from 'airflow-typescript';

const DEFAULT_MYSQL_CONN_ID = 'mysql_default';
const CONNECTION_TEST_TIMEOUT_MS = 10_000;

export const mysqlConnectionTestProvider: ConnectionTestProvider = Object.freeze({
  connectionTypes: Object.freeze(['mysql']),
  async testConnection(
    connection: ConnectionResult,
    options?: { readonly signal?: AbortSignal },
  ): Promise<string> {
    const signal = options?.signal;
    if (signal?.aborted) {
      throw new Error('MySQL connection test aborted.');
    }

    const active = { client: null as Connection | null };
    let aborted = false;
    let testFailed = false;
    let rejectAbort: ((reason: Error) => void) | null = null;
    const abortPromise = signal === undefined
      ? null
      : new Promise<never>((_resolve, reject) => {
          rejectAbort = reject;
        });
    const abort = (): void => {
      aborted = true;
      active.client?.destroy();
      rejectAbort?.(new Error('MySQL connection test aborted.'));
    };
    signal?.addEventListener('abort', abort, { once: true });

    try {
      const connectionPromise = createConnection(createConnectionOptions(
        connection,
        null,
        CONNECTION_TEST_TIMEOUT_MS,
      )).then((connectedClient) => {
        active.client = connectedClient;
        if (signal?.aborted) {
          aborted = true;
          connectedClient.destroy();
          throw new Error('MySQL connection test aborted.');
        }
        return connectedClient;
      });
      const connectedClient = abortPromise === null
        ? await connectionPromise
        : await Promise.race([connectionPromise, abortPromise]);
      await connectedClient.ping();
      return 'MySQL connection test succeeded.';
    } catch (error) {
      testFailed = true;
      throw error;
    } finally {
      signal?.removeEventListener('abort', abort);
      if (active.client !== null && !aborted) {
        await active.client.end().catch((error: unknown) => {
          if (!testFailed && !aborted) {
            throw error;
          }
        });
      }
    }
  },
});

export const mysqlConnectionProvider: ConnectionProvider = Object.freeze({
  name: 'mysql',
  airflowProvider: Object.freeze({
    packageName: 'airflow-typescript-provider-mysql',
    name: 'MySQL',
    description: 'MySQL hook for airflow-typescript.',
    version: '0.1.0',
    documentationUrl: null,
  }),
  defaultConnections: Object.freeze([
    Object.freeze({
      connectionId: DEFAULT_MYSQL_CONN_ID,
      connType: 'mysql',
      host: 'mysql',
      login: 'root',
      schema: 'airflow',
    }),
  ]),
  connectionTestProvider: mysqlConnectionTestProvider,
});

export interface MySqlHookOptions {
  readonly mysqlConnId?: string;
  readonly schema?: string;
  readonly connectionTimeoutMs?: number;
  readonly initCommand?: string;
}

export class MySqlHook {
  readonly mysqlConnId: string;
  readonly schema: string | null;
  readonly connectionTimeoutMs: number | null;
  readonly initCommand: string | null;

  constructor(options: MySqlHookOptions = {}) {
    const mysqlConnId = options.mysqlConnId ?? DEFAULT_MYSQL_CONN_ID;
    if (typeof mysqlConnId !== 'string' || mysqlConnId.trim().length === 0 || mysqlConnId.length > 250) {
      throw new TypeError('MySQL connection ID must contain 1 through 250 characters.');
    }
    if (options.schema !== undefined &&
        (typeof options.schema !== 'string' || options.schema.trim().length === 0)) {
      throw new TypeError('MySQL schema must be a non-empty string.');
    }
    if (options.connectionTimeoutMs !== undefined &&
        (!Number.isSafeInteger(options.connectionTimeoutMs) || options.connectionTimeoutMs < 0)) {
      throw new RangeError('MySQL connection timeout must be a non-negative safe integer.');
    }
    if (options.initCommand !== undefined &&
        (typeof options.initCommand !== 'string' || options.initCommand.trim().length === 0)) {
      throw new TypeError('MySQL init command must be a non-empty string.');
    }

    this.mysqlConnId = mysqlConnId;
    this.schema = options.schema ?? null;
    this.connectionTimeoutMs = options.connectionTimeoutMs ?? null;
    this.initCommand = options.initCommand ?? null;
    Object.freeze(this);
  }

  async getConnection(resolved?: ConnectionResult): Promise<Connection> {
    if (resolved !== undefined && resolved.id !== this.mysqlConnId) {
      throw new TypeError('Resolved MySQL connection ID does not match the hook.');
    }
    const configuredConnection = resolved ?? await getClient().getConnectionOrThrow(this.mysqlConnId);
    const connection = await createConnection(createConnectionOptions(
      configuredConnection,
      this.schema,
      this.connectionTimeoutMs,
    ));
    try {
      if (this.initCommand !== null) {
        await connection.execute({ sql: this.initCommand });
      }
      return connection;
    } catch (error) {
      await connection.end().catch(() => undefined);
      throw error;
    }
  }

  async withConnection<T>(action: (connection: Connection) => Promise<T> | T, resolved?: ConnectionResult): Promise<T> {
    if (typeof action !== 'function') {
      throw new TypeError('MySQL connection action must be a function.');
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
        await connection.end();
      } catch (error) {
        if (!actionFailed) {
          throw error;
        }
      }
    }
  }

  async run(sql: string, parameters: readonly ExecuteValues[] = []): Promise<QueryResult> {
    validateQuery(sql, parameters);
    return await this.withConnection(async (connection) => {
      const [result] = await connection.execute<QueryResult>(sql, [...parameters]);
      return result;
    });
  }

  async getRecords<Row extends RowDataPacket = RowDataPacket>(
    sql: string,
    parameters: readonly ExecuteValues[] = [],
  ): Promise<readonly Row[]> {
    const result = await this.run(sql, parameters);
    if (!Array.isArray(result)) {
      throw new TypeError('MySQL query did not return records.');
    }
    return result as unknown as readonly Row[];
  }

  async getFirst<Row extends RowDataPacket = RowDataPacket>(
    sql: string,
    parameters: readonly ExecuteValues[] = [],
  ): Promise<Row | null> {
    return (await this.getRecords<Row>(sql, parameters))[0] ?? null;
  }
}

export const mysqlSqlYamlAdapter: SqlYamlAdapter = Object.freeze<SqlYamlAdapter>({
  connectionTypes: Object.freeze(['mysql']),
  dialect: 'mysql',
  async withConnection(options, action) {
    const hook = new MySqlHook({
      mysqlConnId: options.connectionId,
      ...(options.database === null ? {} : { schema: options.database }),
    });
    return await hook.withConnection(async (connection) => {
      await connection.query('SET autocommit = 1');
      const query = async (sql: string, parameters: SqlYamlParameters) => {
        if (parameters !== null && !Array.isArray(parameters)) {
          throw new TypeError('MySQL SQL parameters must be positional.');
        }
        const values = parameters === null ? [] : [...parameters] as unknown as ExecuteValues[];
        const [result, fields] = values.length === 0
          ? await connection.query({ sql, rowsAsArray: true, supportBigNumbers: true })
          : await connection.execute({ sql, rowsAsArray: true, supportBigNumbers: true }, values);
        const rows = !Array.isArray(result) ? null : result.some((row: unknown) => !Array.isArray(row))
          ? Array.isArray(result[0]) ? result[0] as unknown[][] : null : result as unknown[][];
        return { rows, fields };
      };
      return await action({
        async begin() { await connection.beginTransaction(); },
        async commit() { await connection.commit(); },
        async rollback() { await connection.rollback(); },
        async execute(sql, parameters, fetch) {
          const result = await query(sql, parameters);
          return fetch ? result.rows : null;
        },
        async firstCell(sql, parameters) {
          const result = await query(sql, parameters);
          const row = result.rows?.[0];
          if (row === undefined) return { found: false };
          return { found: true, value: row[0], numericText: [0, 8, 246].includes(result.fields?.[0]?.columnType ?? -1) };
        },
        async firstRow(sql, parameters) {
          const result = await query(sql, parameters);
          const row = result.rows?.[0];
          if (row === undefined) return null;
          return row.map((value, index) => ({
            value, numericText: [0, 8, 246].includes(result.fields?.[index]?.columnType ?? -1),
            integerText: result.fields?.[index]?.columnType === 8,
          }));
        },
      });
    }, options.connection);
  },
});

function createConnectionOptions(
  connection: ConnectionResult,
  schema: string | null,
  connectionTimeoutMs: number | null,
): ConnectionOptions {
  if (connection.type.toLowerCase() !== 'mysql') {
    throw new TypeError(
      `Connection "${connection.id}" has type "${connection.type}"; a MySQL connection is required.`,
    );
  }

  const extra = connection.extra ?? {};
  const socketPath = stringExtra(extra, 'unix_socket');
  const host = connection.host?.trim() ?? '';
  if (host.length === 0 && socketPath === null) {
    throw new TypeError(`MySQL connection "${connection.id}" requires a host or unix_socket.`);
  }
  if (connection.login === null || connection.login.trim().length === 0) {
    throw new TypeError(`MySQL connection "${connection.id}" requires a login.`);
  }

  if (connection.port !== null &&
      (!Number.isSafeInteger(connection.port) || connection.port < 1 || connection.port > 65_535)) {
    throw new RangeError('MySQL port must be between 1 and 65535.');
  }

  const charset = stringExtra(extra, 'charset');
  const ssl = readSslOptions(extra);
  const database = schema ?? connection.schema;
  return {
    ...(socketPath === null ? { host } : { socketPath }),
    user: connection.login,
    ...(connection.password === null ? {} : { password: connection.password }),
    ...(database === null ? {} : { database }),
    ...(connection.port === null ? {} : { port: connection.port }),
    ...(charset === null ? {} : { charset }),
    ...(ssl === undefined ? {} : { ssl }),
    ...(connectionTimeoutMs === null ? {} : { connectTimeout: connectionTimeoutMs }),
  };
}

function validateQuery(sql: string, parameters: readonly ExecuteValues[]): void {
  if (typeof sql !== 'string' || sql.trim().length === 0) {
    throw new TypeError('MySQL query must contain SQL.');
  }
  if (!Array.isArray(parameters)) {
    throw new TypeError('MySQL query parameters must be an array.');
  }
}

function stringExtra(extra: Readonly<Record<string, unknown>>, key: string): string | null {
  const value = extra[key];
  if (value === undefined || value === null) {
    return null;
  }
  if (typeof value !== 'string' || value.trim().length === 0) {
    throw new TypeError(`MySQL connection extra "${key}" must be a non-empty string.`);
  }
  return value;
}

function readSslOptions(extra: Readonly<Record<string, unknown>>): ConnectionOptions['ssl'] | undefined {
  const value = extra.ssl;
  if (value === undefined || value === null || value === false) {
    return undefined;
  }
  if (value === true) {
    return {};
  }
  if (typeof value === 'string') {
    const trimmedValue = value.trim();
    if (trimmedValue.length === 0) {
      throw new TypeError('MySQL connection extra "ssl" must not be an empty string.');
    }
    if (trimmedValue.startsWith('{')) {
      let parsed: unknown;
      try {
        parsed = JSON.parse(trimmedValue) as unknown;
      } catch {
        throw new TypeError('MySQL connection extra "ssl" must contain valid JSON options.');
      }
      if (!isRecord(parsed)) {
        throw new TypeError('MySQL connection extra "ssl" JSON must be an object.');
      }
      return parsed as NonNullable<ConnectionOptions['ssl']>;
    }
    return trimmedValue;
  }
  if (!isRecord(value)) {
    throw new TypeError('MySQL connection extra "ssl" must be a boolean, string, or options object.');
  }
  return { ...value } as NonNullable<ConnectionOptions['ssl']>;
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}
