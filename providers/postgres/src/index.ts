import { Client } from 'pg';
import type { ClientConfig, QueryArrayResult, QueryResult, QueryResultRow } from 'pg';
import { getClient } from 'airflow-typescript';
import type { ConnectionResult, SqlYamlAdapter } from 'airflow-typescript';
import type { ConnectionProvider } from 'airflow-typescript';

export const postgresConnectionProvider: ConnectionProvider = Object.freeze({
  name: 'postgres',
  airflowProvider: Object.freeze({
    packageName: 'airflow-typescript-provider-postgres',
    name: 'PostgreSQL',
    description: 'PostgreSQL hook for airflow-typescript.',
    version: '0.1.0',
    documentationUrl: null,
  }),
  defaultConnections: Object.freeze([
    Object.freeze({
      connectionId: 'postgres_default',
      connType: 'postgres',
      host: 'postgres',
      login: 'postgres',
      password: 'airflow',
      schema: 'airflow',
    }),
  ]),
});

export interface PostgresHookOptions {
  readonly postgresConnId?: string;
  readonly database?: string;
  readonly options?: string;
  readonly connectionTimeoutMs?: number;
}

export class PostgresHook {
  readonly postgresConnId: string;
  readonly database: string | null;
  readonly options: string | null;
  readonly connectionTimeoutMs: number | null;

  constructor(options: PostgresHookOptions = {}) {
    const postgresConnId = options.postgresConnId ?? 'postgres_default';
    if (typeof postgresConnId !== 'string' || postgresConnId.trim().length === 0 || postgresConnId.length > 250) {
      throw new TypeError('PostgreSQL connection ID must contain 1 through 250 characters.');
    }
    if (options.options !== undefined && typeof options.options !== 'string') {
      throw new TypeError('PostgreSQL options must be a string.');
    }
    if (options.database !== undefined && (typeof options.database !== 'string' || options.database.trim().length === 0)) {
      throw new TypeError('PostgreSQL database must be a non-empty string.');
    }
    if (options.connectionTimeoutMs !== undefined &&
        (!Number.isSafeInteger(options.connectionTimeoutMs) || options.connectionTimeoutMs < 0)) {
      throw new RangeError('PostgreSQL connection timeout must be a non-negative safe integer.');
    }
    this.postgresConnId = postgresConnId;
    this.database = options.database ?? null;
    this.options = options.options ?? null;
    this.connectionTimeoutMs = options.connectionTimeoutMs ?? null;
    Object.freeze(this);
  }

  async getConnection(resolved?: ConnectionResult): Promise<Client> {
    if (resolved !== undefined && resolved.id !== this.postgresConnId) {
      throw new TypeError('Resolved PostgreSQL connection ID does not match the hook.');
    }
    const connection = resolved ?? await getClient().getConnectionOrThrow(this.postgresConnId);
    validatePostgresConnection(connection);
    const sslMode = readSslMode(connection.extra ?? {});
    const modes = sslMode === 'allow'
      ? ['disable', 'prefer']
      : sslMode === 'prefer'
        ? ['prefer', 'disable']
        : [sslMode];
    let lastError: unknown;
    for (let index = 0; index < modes.length; index += 1) {
      const mode = modes[index] ?? null;
      const client = new Client(await createClientConfig(
        connection,
        this.database,
        this.options,
        this.connectionTimeoutMs,
        mode,
      ));
      try {
        await client.connect();
        return client;
      } catch (error) {
        lastError = error;
        await client.end().catch(() => undefined);
        if (index + 1 === modes.length || !isSslFallbackError(error)) {
          throw error;
        }
      }
    }
    throw lastError;
  }

  async withConnection<T>(action: (client: Client) => Promise<T> | T, resolved?: ConnectionResult): Promise<T> {
    if (typeof action !== 'function') {
      throw new TypeError('PostgreSQL connection action must be a function.');
    }
    const client = await this.getConnection(resolved);
    let actionFailed = false;
    try {
      return await action(client);
    } catch (error) {
      actionFailed = true;
      throw error;
    } finally {
      try {
        await client.end();
      } catch (error) {
        if (!actionFailed) {
          throw error;
        }
      }
    }
  }

  async run<Row extends QueryResultRow = QueryResultRow>(
    sql: string,
    parameters: readonly unknown[] = [],
  ): Promise<QueryResult<Row>> {
    if (typeof sql !== 'string' || sql.trim().length === 0) {
      throw new TypeError('PostgreSQL query must contain SQL.');
    }
    if (!Array.isArray(parameters)) {
      throw new TypeError('PostgreSQL query parameters must be an array.');
    }
    return await this.withConnection((client) => client.query<Row>(sql, [...parameters]));
  }

  async getRecords<Row extends QueryResultRow = QueryResultRow>(
    sql: string,
    parameters: readonly unknown[] = [],
  ): Promise<readonly Row[]> {
    return (await this.run<Row>(sql, parameters)).rows;
  }

  async getFirst<Row extends QueryResultRow = QueryResultRow>(
    sql: string,
    parameters: readonly unknown[] = [],
  ): Promise<Row | null> {
    return (await this.getRecords<Row>(sql, parameters))[0] ?? null;
  }
}

export const postgresSqlYamlAdapter: SqlYamlAdapter = Object.freeze<SqlYamlAdapter>({
  connectionTypes: Object.freeze(['postgres', 'postgresql']),
  dialect: 'postgres',
  async withConnection(options, action) {
    const hook = new PostgresHook({
      postgresConnId: options.connectionId,
      ...(options.database === null ? {} : { database: options.database }),
    });
    return await hook.withConnection(async (client) => {
      const query = async (sql: string, parameters: import('airflow-typescript').SqlYamlParameters):
        Promise<QueryArrayResult<unknown[]> | undefined> => {
        if (parameters !== null && !Array.isArray(parameters)) {
          throw new TypeError('PostgreSQL SQL parameters must be positional.');
        }
        const result = await client.query<unknown[]>({
          text: sql,
          ...(parameters === null ? {} : { values: [...parameters] }),
          rowMode: 'array',
        });
        return Array.isArray(result) ? result.at(-1) as QueryArrayResult<unknown[]> | undefined : result;
      };
      return await action({
        async begin() { await client.query('BEGIN'); },
        async commit() { await client.query('COMMIT'); },
        async rollback() { await client.query('ROLLBACK'); },
        async execute(sql, parameters, fetch) {
          const result = await query(sql, parameters);
          return !fetch || result === undefined || result.fields.length === 0 ? null : result.rows;
        },
        async firstCell(sql, parameters) {
          const result = await query(sql, parameters);
          const row = result?.rows[0];
          if (row === undefined) return { found: false };
          const type = result?.fields[0]?.dataTypeID;
          return { found: true, value: row[0], numericText: type === 20 || type === 1700 };
        },
        async firstRow(sql, parameters) {
          const result = await query(sql, parameters);
          const row = result?.rows[0];
          if (row === undefined) return null;
          return row.map((value, index) => {
            const type = result?.fields[index]?.dataTypeID;
            return { value, numericText: type === 20 || type === 1700, integerText: type === 20 };
          });
        },
      });
    }, options.connection);
  },
});

async function createClientConfig(
  connection: ConnectionResult,
  database: string | null,
  options: string | null,
  connectionTimeoutMs: number | null,
  sslMode: string | null,
): Promise<ClientConfig> {
  const extra = connection.extra ?? {};
  const ssl = extra.ssl;
  if (ssl !== undefined && ssl !== null && typeof ssl === 'object' && !Array.isArray(ssl) &&
      (readSslMode(extra) !== null || ['sslcert', 'sslkey', 'sslrootcert'].some((key) => extra[key] !== undefined))) {
    throw new TypeError('PostgreSQL SSL extras must use either ssl options or sslmode and certificate paths.');
  }

  const uri = new URL('postgresql://localhost');
  uri.username = connection.login ?? '';
  if (connection.password !== null) {
    uri.password = connection.password;
  }
  const host = connection.host;
  if (host !== null && host.startsWith('/')) {
    uri.searchParams.set('host', host);
  } else if (host !== null) {
    uri.hostname = host;
  }
  if (connection.port !== null) {
    if (connection.port < 1 || connection.port > 65_535) {
      throw new RangeError('PostgreSQL port must be between 1 and 65535.');
    }
    uri.port = String(connection.port);
  }
  const selectedDatabase = database ?? connection.schema;
  if (selectedDatabase !== null) {
    uri.pathname = `/${selectedDatabase}`;
  }

  for (const [key, value] of Object.entries(extra)) {
    if (value === null || value === undefined || typeof value === 'object') {
      continue;
    }
    if (key === 'sslmode' || key === 'uselibpqcompat') {
      continue;
    }
    if (sslMode === 'disable' && ['sslcert', 'sslkey', 'sslrootcert'].includes(key)) {
      continue;
    }
    if (key === 'host' || key === 'port' || key === 'user' || key === 'password' ||
        key === 'database' || key === 'dbname') {
      continue;
    }
    uri.searchParams.set(key, String(value));
  }
  if (sslMode !== null) {
    uri.searchParams.set('sslmode', sslMode);
    uri.searchParams.set('uselibpqcompat', 'true');
  }
  if (options !== null) {
    uri.searchParams.set('options', options);
  }

  const sslConfig = isRecord(ssl) ? ssl as NonNullable<ClientConfig['ssl']> : undefined;
  return {
    connectionString: uri.toString(),
    ...(sslConfig === undefined ? {} : { ssl: sslConfig }),
    ...(connectionTimeoutMs === null ? {} : { connectionTimeoutMillis: connectionTimeoutMs }),
  };
}

function validatePostgresConnection(connection: ConnectionResult): void {
  if (connection.type !== 'postgres' && connection.type !== 'postgresql') {
    throw new TypeError(
      `Connection "${connection.id}" has type "${connection.type}"; a PostgreSQL connection is required.`,
    );
  }
  if (connection.host === null || connection.host.trim().length === 0) {
    throw new TypeError(`PostgreSQL connection "${connection.id}" requires a host.`);
  }
  if (connection.login === null || connection.login.trim().length === 0) {
    throw new TypeError(`PostgreSQL connection "${connection.id}" requires a login.`);
  }
}

function stringExtra(extra: Readonly<Record<string, unknown>>, key: string): string | null {
  const value = extra[key];
  if (value === undefined || value === null) {
    return null;
  }
  if (typeof value !== 'string') {
    throw new TypeError(`PostgreSQL connection extra "${key}" must be a string.`);
  }
  return value.toLowerCase();
}

function readSslMode(extra: Readonly<Record<string, unknown>>): string | null {
  const sslMode = stringExtra(extra, 'sslmode');
  if (sslMode !== null &&
      !['allow', 'disable', 'prefer', 'require', 'verify-ca', 'verify-full'].includes(sslMode)) {
    throw new TypeError(`Unsupported PostgreSQL sslmode "${sslMode}".`);
  }
  return sslMode;
}

function isSslFallbackError(error: unknown): boolean {
  if (!(error instanceof Error)) {
    return false;
  }
  return error.message.includes('The server does not support SSL connections') ||
    /\bno encryption\b/iu.test(error.message);
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}
