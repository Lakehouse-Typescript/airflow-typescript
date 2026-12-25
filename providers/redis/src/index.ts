import { readFileSync } from 'node:fs';
import { createClient, createCluster } from 'redis';
import { getClient } from 'airflow-typescript';
import type { ConnectionResult, ConnectionProvider, ConnectionTestProvider } from 'airflow-typescript';

const DEFAULT_REDIS_CONN_ID = 'redis_default';
const DEFAULT_REDIS_PORT = 6379;
const CONNECTION_TEST_TIMEOUT_MS = 10_000;

type StandaloneRedisClient = ReturnType<typeof createClient>;
type ClusterRedisClient = ReturnType<typeof createCluster>;
type RedisClientOptions = NonNullable<Parameters<typeof createClient>[0]>;
type RedisClusterOptions = Parameters<typeof createCluster>[0];
export type RedisConnection = StandaloneRedisClient | ClusterRedisClient;

export interface RedisHookOptions {
  readonly redisConnId?: string;
  readonly connectionTimeoutMs?: number;
  readonly onError?: (error: Error) => void;
}

export class RedisHook {
  readonly redisConnId: string;
  readonly connectionTimeoutMs: number | null;
  readonly #onError: ((error: Error) => void) | undefined;

  constructor(options: RedisHookOptions = {}) {
    const redisConnId = options.redisConnId ?? DEFAULT_REDIS_CONN_ID;
    if (typeof redisConnId !== 'string' || redisConnId.trim().length === 0 || redisConnId.length > 250) {
      throw new TypeError('Redis connection ID must contain 1 through 250 characters.');
    }
    if (options.connectionTimeoutMs !== undefined &&
        (!Number.isSafeInteger(options.connectionTimeoutMs) || options.connectionTimeoutMs < 0)) {
      throw new RangeError('Redis connection timeout must be a non-negative safe integer.');
    }
    if (options.onError !== undefined && typeof options.onError !== 'function') {
      throw new TypeError('Redis error handler must be a function.');
    }
    this.redisConnId = redisConnId;
    this.connectionTimeoutMs = options.connectionTimeoutMs ?? null;
    this.#onError = options.onError;
    Object.freeze(this);
  }

  async getConnection(): Promise<RedisConnection> {
    const connection = await getConnectionResult(this.redisConnId);
    return await connectRedisClient(connection, this.connectionTimeoutMs, this.#onError);
  }

  async withConnection<T>(action: (client: RedisConnection) => Promise<T> | T): Promise<T> {
    if (typeof action !== 'function') {
      throw new TypeError('Redis connection action must be a function.');
    }
    const client = await this.getConnection();
    let actionFailed = false;
    try {
      return await action(client);
    } catch (error) {
      actionFailed = true;
      throw error;
    } finally {
      try {
        await client.close();
      } catch (error) {
        if (!actionFailed) {
          throw error;
        }
      }
    }
  }
}

export const redisConnectionTestProvider: ConnectionTestProvider = Object.freeze({
  connectionTypes: Object.freeze(['redis']),
  async testConnection(
    connection: ConnectionResult,
    options?: { readonly signal?: AbortSignal },
  ): Promise<string> {
    const signal = options?.signal;
    if (signal?.aborted) {
      throw new Error('Redis connection test aborted.');
    }

    const client = createRedisClient(connection, CONNECTION_TEST_TIMEOUT_MS);
    client.on('error', () => undefined);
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
      client.destroy();
      rejectAbort?.(new Error('Redis connection test aborted.'));
    };
    signal?.addEventListener('abort', abort, { once: true });

    try {
      const connectPromise = client.connect();
      if (abortPromise === null) {
        await connectPromise;
      } else {
        await Promise.race([connectPromise, abortPromise]);
      }
      await client.ping();
      return 'Redis connection test succeeded.';
    } catch (error) {
      testFailed = true;
      throw error;
    } finally {
      signal?.removeEventListener('abort', abort);
      if (aborted || testFailed) {
        client.destroy();
      } else {
        await client.close();
      }
    }
  },
});

export const redisConnectionProvider: ConnectionProvider = Object.freeze({
  name: 'redis',
  airflowProvider: Object.freeze({
    packageName: 'airflow-typescript-provider-redis',
    name: 'Redis',
    description: 'Redis hook for airflow-typescript.',
    version: '0.2.0',
    documentationUrl: null,
  }),
  defaultConnections: Object.freeze([
    Object.freeze({
      connectionId: DEFAULT_REDIS_CONN_ID,
      connType: 'redis',
      host: 'localhost',
      port: DEFAULT_REDIS_PORT,
      extra: Object.freeze({ db: 0 }),
    }),
  ]),
  connectionTestProvider: redisConnectionTestProvider,
});

async function getConnectionResult(redisConnId: string): Promise<ConnectionResult> {
  return await getClient().getConnectionOrThrow(redisConnId);
}

async function connectRedisClient(
  connection: ConnectionResult,
  connectionTimeoutMs: number | null,
  onError: ((error: Error) => void) | undefined,
): Promise<RedisConnection> {
  const client = createRedisClient(connection, connectionTimeoutMs);
  client.on('error', (error) => onError?.(error));
  try {
    await client.connect();
    return client;
  } catch (error) {
    client.destroy();
    throw error;
  }
}

function createRedisClient(
  connection: ConnectionResult,
  connectionTimeoutMs: number | null,
): RedisConnection {
  const options = readRedisOptions(connection, connectionTimeoutMs);
  if (!options.cluster) {
    return createClient(options.clientOptions);
  }
  return createCluster({
    rootNodes: options.rootNodes,
    defaults: options.clientOptions,
  });
}

function readRedisOptions(
  connection: ConnectionResult,
  connectionTimeoutMs: number | null,
): {
  readonly cluster: boolean;
  readonly clientOptions: RedisClientOptions;
  readonly rootNodes: RedisClusterOptions['rootNodes'];
} {
  if (connection.type.toLowerCase() !== 'redis') {
    throw new TypeError(
      `Connection "${connection.id}" has type "${connection.type}"; a Redis connection is required.`,
    );
  }

  const extra = connection.extra ?? {};
  const host = connection.host?.trim() ?? '';
  if (host.length === 0) {
    throw new TypeError(`Redis connection "${connection.id}" requires a host.`);
  }
  const port = connection.port ?? DEFAULT_REDIS_PORT;
  if (!Number.isSafeInteger(port) || port < 1 || port > 65_535) {
    throw new RangeError('Redis port must be between 1 and 65535.');
  }

  const username = optionalCredential(connection.login);
  const password = optionalCredential(connection.password);
  const cluster = booleanExtra(extra, 'cluster', false);
  const database = readDatabase(connection, extra);
  if (cluster && database !== 0) {
    throw new RangeError('Redis Cluster supports database 0 only.');
  }

  const socket = readSocketOptions(host, port, extra, connectionTimeoutMs);
  const clientOptions = {
    ...(username === null ? {} : { username }),
    ...(password === null ? {} : { password }),
    ...(cluster ? {} : { database }),
    socket,
  };
  const startupNodes = cluster ? readStartupNodes(extra, host, port) : [];
  const rootNodes = startupNodes.map((node) => ({
    ...(username === null ? {} : { username }),
    ...(password === null ? {} : { password }),
    socket: readSocketOptions(node.host, node.port, extra, connectionTimeoutMs),
  }));

  return { cluster, clientOptions, rootNodes };
}

function readDatabase(
  connection: ConnectionResult,
  extra: Readonly<Record<string, unknown>>,
): number {
  const value = extra.db ?? connection.schema ?? 0;
  const database = typeof value === 'number'
    ? value
    : typeof value === 'string' && /^\d+$/u.test(value)
      ? Number(value)
      : Number.NaN;
  if (!Number.isSafeInteger(database) || database < 0) {
    throw new TypeError('Redis database must be a non-negative safe integer.');
  }
  return database;
}

function readSocketOptions(
  host: string,
  port: number,
  extra: Readonly<Record<string, unknown>>,
  connectionTimeoutMs: number | null,
): NonNullable<RedisClientOptions['socket']> {
  const connectTimeout = connectionTimeoutMs;
  const base = {
    host,
    port,
    ...(connectTimeout === null ? {} : { connectTimeout }),
  };
  if (!booleanExtra(extra, 'ssl', false)) {
    return base;
  }

  const verifyMode = stringExtra(extra, 'ssl_cert_reqs')?.toLowerCase() ?? 'required';
  if (!['required', 'require', 'optional', 'none'].includes(verifyMode)) {
    throw new TypeError(`Unsupported Redis ssl_cert_reqs value "${verifyMode}".`);
  }
  const sslOptions = {
    tls: true as const,
    rejectUnauthorized: verifyMode === 'required' || verifyMode === 'require',
    ...(booleanExtra(extra, 'ssl_check_hostname', false)
      ? {}
      : { checkServerIdentity: () => undefined }),
    ...optionalTlsFile(extra, 'ssl_ca_certs', 'ca'),
    ...optionalTlsFile(extra, 'ssl_certfile', 'cert'),
    ...optionalTlsFile(extra, 'ssl_keyfile', 'key'),
    ...(connectTimeout === null ? {} : { connectTimeout }),
  };
  return { ...base, ...sslOptions };
}

function optionalTlsFile(
  extra: Readonly<Record<string, unknown>>,
  extraKey: string,
  optionKey: 'ca' | 'cert' | 'key',
): { readonly [key in typeof optionKey]?: Buffer } {
  const filePath = stringExtra(extra, extraKey);
  return filePath === null ? {} : { [optionKey]: readFileSync(filePath) };
}

function readStartupNodes(
  extra: Readonly<Record<string, unknown>>,
  host: string,
  port: number,
): readonly { readonly host: string; readonly port: number }[] {
  const value = extra.startup_nodes;
  if (value === undefined || value === null || value === '') {
    return [{ host, port }];
  }
  if (typeof value !== 'string') {
    throw new TypeError('Redis connection extra "startup_nodes" must be a comma-separated string.');
  }
  const nodes = value.split(',').map((entry) => {
    const match = /^\s*(\[[^\]]+\]|[^:,\s]+)(?::(\d+))?\s*$/u.exec(entry);
    if (match === null) {
      throw new TypeError(`Redis startup node "${entry}" must use host:port format.`);
    }
    const nodeHost = (match[1] ?? '').replace(/^\[|\]$/gu, '');
    const nodePort = match[2] === undefined ? DEFAULT_REDIS_PORT : Number(match[2]);
    if (nodeHost.length === 0 || !Number.isSafeInteger(nodePort) || nodePort < 1 || nodePort > 65_535) {
      throw new TypeError(`Redis startup node "${entry}" has an invalid host or port.`);
    }
    return { host: nodeHost, port: nodePort };
  });
  if (nodes.length === 0) {
    throw new TypeError('Redis connection extra "startup_nodes" must include at least one node.');
  }
  return nodes;
}

function optionalCredential(value: string | null): string | null {
  if (value === null || value.trim().length === 0 || ['none', 'false'].includes(value.toLowerCase())) {
    return null;
  }
  return value;
}

function booleanExtra(
  extra: Readonly<Record<string, unknown>>,
  key: string,
  fallback: boolean,
): boolean {
  const value = extra[key];
  if (value === undefined || value === null) {
    return fallback;
  }
  if (typeof value === 'boolean') {
    return value;
  }
  if (typeof value === 'string') {
    if (value.toLowerCase() === 'true') return true;
    if (value.toLowerCase() === 'false') return false;
  }
  throw new TypeError(`Redis connection extra "${key}" must be a boolean.`);
}

function stringExtra(extra: Readonly<Record<string, unknown>>, key: string): string | null {
  const value = extra[key];
  if (value === undefined || value === null) {
    return null;
  }
  if (typeof value !== 'string' || value.trim().length === 0) {
    throw new TypeError(`Redis connection extra "${key}" must be a non-empty string.`);
  }
  return value;
}
