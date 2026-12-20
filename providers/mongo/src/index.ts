import { isIP } from 'node:net';
import { domainToASCII } from 'node:url';
import { MongoClient } from 'mongodb';
import type { Collection, Db, Document, MongoClientOptions } from 'mongodb';
import { getClient } from 'airflow-typescript';
import type {
  ConnectionProvider,
  ConnectionResult,
  ConnectionTestProvider,
} from 'airflow-typescript';

export const DEFAULT_MONGO_CONN_ID = 'mongo_default';
const DEFAULT_MONGO_PORT = 27017;
const CONNECTION_TEST_TIMEOUT_MS = 10_000;

export const mongoConnectionTestProvider: ConnectionTestProvider = Object.freeze({
  connectionTypes: Object.freeze(['mongo', 'mongodb']),
  async testConnection(
    connection: ConnectionResult,
    options?: { readonly signal?: AbortSignal },
  ): Promise<string> {
    const signal = options?.signal;
    if (signal?.aborted) {
      throw new Error('MongoDB connection test aborted.');
    }

    const client = createMongoClient(connection, undefined, CONNECTION_TEST_TIMEOUT_MS, CONNECTION_TEST_TIMEOUT_MS);
    let closePromise: Promise<void> | null = null;
    const close = (): Promise<void> => {
      closePromise ??= client.close();
      return closePromise;
    };
    let rejectAbort: ((reason: Error) => void) | null = null;
    const abortPromise = signal === undefined
      ? null
      : new Promise<never>((_resolve, reject) => {
          rejectAbort = reject;
        });
    const abort = (): void => {
      void close().catch(() => undefined);
      rejectAbort?.(new Error('MongoDB connection test aborted.'));
    };
    signal?.addEventListener('abort', abort, { once: true });

    let testFailed = false;
    try {
      if (signal?.aborted) {
        abort();
        throw new Error('MongoDB connection test aborted.');
      }
      const connectAndPing = async (): Promise<void> => {
        await client.connect();
        await client.db('admin').command({ ping: 1 });
      };
      if (abortPromise === null) {
        await connectAndPing();
      } else {
        await Promise.race([connectAndPing(), abortPromise]);
      }
      return 'MongoDB connection test succeeded.';
    } catch (error) {
      testFailed = true;
      throw error;
    } finally {
      signal?.removeEventListener('abort', abort);
      try {
        await close();
      } catch (error) {
        if (!testFailed) {
          throw error;
        }
      }
    }
  },
});

export const mongoConnectionProvider: ConnectionProvider = Object.freeze({
  name: 'mongo',
  airflowProvider: Object.freeze({
    packageName: 'airflow-typescript-provider-mongo',
    name: 'MongoDB',
    description: 'MongoDB hook for airflow-typescript.',
    version: '0.1.0',
    documentationUrl: null,
  }),
  defaultConnections: Object.freeze([
    Object.freeze({
      connectionId: DEFAULT_MONGO_CONN_ID,
      connType: 'mongo',
      host: 'localhost',
      port: DEFAULT_MONGO_PORT,
    }),
  ]),
  connectionTestProvider: mongoConnectionTestProvider,
});

export interface MongoHookOptions {
  readonly mongoConnId?: string;
  readonly databaseName?: string;
  readonly clientOptions?: MongoClientOptions;
  readonly connectionTimeoutMs?: number;
}

export class MongoHook {
  readonly mongoConnId: string;
  readonly databaseName: string | null;
  readonly clientOptions: MongoClientOptions;
  readonly connectionTimeoutMs: number | null;
  #connectionPromise: Promise<MongoClient> | null = null;

  constructor(options: MongoHookOptions = {}) {
    const mongoConnId = options.mongoConnId ?? DEFAULT_MONGO_CONN_ID;
    if (typeof mongoConnId !== 'string' || mongoConnId.trim().length === 0 || mongoConnId.length > 250) {
      throw new TypeError('MongoDB connection ID must contain 1 through 250 characters.');
    }
    if (options.databaseName !== undefined &&
        (typeof options.databaseName !== 'string' || options.databaseName.trim().length === 0)) {
      throw new TypeError('MongoDB database name must be a non-empty string.');
    }
    if (options.clientOptions !== undefined &&
        (options.clientOptions === null || typeof options.clientOptions !== 'object' ||
          Array.isArray(options.clientOptions))) {
      throw new TypeError('MongoDB client options must be an object.');
    }
    if (options.connectionTimeoutMs !== undefined &&
        (!Number.isSafeInteger(options.connectionTimeoutMs) || options.connectionTimeoutMs < 0)) {
      throw new RangeError('MongoDB connection timeout must be a non-negative safe integer.');
    }

    this.mongoConnId = mongoConnId;
    this.databaseName = options.databaseName ?? null;
    this.clientOptions = Object.freeze({ ...(options.clientOptions ?? {}) });
    this.connectionTimeoutMs = options.connectionTimeoutMs ?? null;
    Object.freeze(this);
  }

  async getConnection(): Promise<MongoClient> {
    return await this.#getOrCreateConnection();
  }

  async #getOrCreateConnection(connection?: ConnectionResult): Promise<MongoClient> {
    if (this.#connectionPromise !== null) {
      return await this.#connectionPromise;
    }

    let pending: Promise<MongoClient>;
    const configuredConnection = connection === undefined
      ? getMongoConnection(this.mongoConnId)
      : Promise.resolve(connection);
    pending = configuredConnection.then((configured) => this.#connect(configured))
      .catch((error: unknown) => {
        if (this.#connectionPromise === pending) {
          this.#connectionPromise = null;
        }
        throw error;
      });
    this.#connectionPromise = pending;
    return await pending;
  }

  async close(): Promise<void> {
    const pending = this.#connectionPromise;
    if (pending === null) {
      return;
    }
    this.#connectionPromise = null;
    const client = await pending.catch(() => null);
    if (client !== null) {
      await client.close();
    }
  }

  async getDatabase(databaseName?: string): Promise<Db> {
    const connection = await getMongoConnection(this.mongoConnId);
    const name = resolveDatabaseName(databaseName ?? this.databaseName, connection.schema);
    return (await this.#getOrCreateConnection(connection)).db(name);
  }

  async getCollection<TSchema extends Document = Document>(
    collectionName: string,
    databaseName?: string,
  ): Promise<Collection<TSchema>> {
    validateName(collectionName, 'MongoDB collection name');
    return (await this.getDatabase(databaseName)).collection<TSchema>(collectionName);
  }

  async withConnection<TResult>(
    action: (client: MongoClient) => Promise<TResult> | TResult,
  ): Promise<TResult> {
    validateAction(action, 'MongoDB connection action');
    return await this.#withTemporaryConnection((client) => action(client));
  }

  async withDatabase<TResult>(
    action: (database: Db) => Promise<TResult> | TResult,
    databaseName?: string,
  ): Promise<TResult> {
    validateAction(action, 'MongoDB database action');
    const connection = await getMongoConnection(this.mongoConnId);
    const name = resolveDatabaseName(databaseName ?? this.databaseName, connection.schema);
    return await this.#withTemporaryConnection(
      (client) => action(client.db(name)),
      connection,
    );
  }

  async withCollection<TSchema extends Document = Document, TResult = unknown>(
    collectionName: string,
    action: (collection: Collection<TSchema>) => Promise<TResult> | TResult,
    databaseName?: string,
  ): Promise<TResult> {
    validateName(collectionName, 'MongoDB collection name');
    validateAction(action, 'MongoDB collection action');
    return await this.withDatabase(
      (database) => action(database.collection<TSchema>(collectionName)),
      databaseName,
    );
  }

  async #connect(connection: ConnectionResult): Promise<MongoClient> {
    const client = createMongoClient(
      connection,
      this.clientOptions,
      this.connectionTimeoutMs ?? undefined,
    );
    try {
      await client.connect();
      return client;
    } catch (error) {
      await client.close().catch(() => undefined);
      throw error;
    }
  }

  async #withTemporaryConnection<TResult>(
    action: (client: MongoClient, connection: ConnectionResult) => Promise<TResult> | TResult,
    configuredConnection?: ConnectionResult,
  ): Promise<TResult> {
    const connection = configuredConnection ?? await getMongoConnection(this.mongoConnId);
    const client = await this.#connect(connection);
    let actionFailed = false;
    try {
      return await action(client, connection);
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

async function getMongoConnection(mongoConnId: string): Promise<ConnectionResult> {
  const connection = await getClient().getConnectionOrThrow(mongoConnId);
  validateMongoConnection(connection);
  return connection;
}

function validateMongoConnection(connection: ConnectionResult): void {
  if (!['mongo', 'mongodb'].includes(connection.type.toLowerCase())) {
    throw new TypeError(
      'Connection "' + connection.id + '" has type "' + connection.type + '"; a MongoDB connection is required.',
    );
  }
}

function createMongoClient(
  connection: ConnectionResult,
  hookOptions?: MongoClientOptions,
  connectionTimeoutMs?: number,
  timeoutCapMs?: number,
): MongoClient {
  validateMongoConnection(connection);
  const uri = buildMongoUri(connection);
  const clientOptions = readMongoClientOptions(
    connection.extra ?? {},
    hookOptions ?? {},
    connectionTimeoutMs,
    timeoutCapMs,
  );
  return new MongoClient(uri, clientOptions);
}

function buildMongoUri(connection: ConnectionResult): string {
  const extra = connection.extra ?? {};
  const srv = booleanExtra(extra, 'srv', false);
  const host = connection.host?.trim() ?? '';
  if (host.length === 0) {
    throw new TypeError('MongoDB connection "' + connection.id + '" requires a host.');
  }

  const port = connection.port;
  if (port !== null && (!Number.isSafeInteger(port) || port < 1 || port > 65_535)) {
    throw new RangeError('MongoDB port must be between 1 and 65535.');
  }
  const hosts = host.split(',').map((entry) => formatMongoHost(entry, port, srv));
  if (srv && hosts.length !== 1) {
    throw new TypeError('MongoDB SRV connections require a single hostname.');
  }

  const login = connection.login;
  const password = connection.password;
  if (password !== null && (login === null || login.length === 0)) {
    throw new TypeError('MongoDB connection password requires a username.');
  }
  if ((login !== null && login.length > 0) && extra.auth !== undefined && extra.auth !== null) {
    throw new TypeError('Set MongoDB credentials in either the connection fields or extra.auth.');
  }
  const userInfo = login === null || login.length === 0
    ? ''
    : encodeURIComponent(login) +
      (password === null ? '' : ':' + encodeURIComponent(password)) + '@';

  const schema = parseMongoSchema(connection.schema);
  for (const key of schema.queryParams.keys()) {
    if (Object.hasOwn(extra, key)) {
      throw new TypeError('MongoDB connection option "' + key + '" is set in both schema and extra.');
    }
  }
  const databasePath = schema.database === null ? '' : '/' + encodeURIComponent(schema.database);
  const query = schema.queryParams.toString();
  const protocol = srv ? 'mongodb+srv://' : 'mongodb://';
  return protocol + userInfo + hosts.join(',') + databasePath + (query.length === 0 ? '' : '?' + query);
}

function formatMongoHost(hostEntry: string, connectionPort: number | null, srv: boolean): string {
  const entry = hostEntry.trim();
  if (entry.length === 0 || /[\s/@?#]/u.test(entry)) {
    throw new TypeError('MongoDB host entries must contain a hostname or IP address.');
  }

  let hostname = entry;
  let entryPort: number | null = null;
  const bracketedIpv6 = /^\[([^\]]+)\](?::(\d+))?$/u.exec(entry);
  if (bracketedIpv6 !== null) {
    hostname = bracketedIpv6[1] ?? '';
    if (isIP(hostname) !== 6) {
      throw new TypeError('MongoDB bracketed hosts must contain a valid IPv6 address.');
    }
    entryPort = parseHostPort(bracketedIpv6[2]);
    hostname = '[' + hostname + ']';
  } else if (isIP(entry) === 6) {
    hostname = '[' + entry + ']';
  } else {
    const hostWithPort = /^([^:]+):(\d+)$/u.exec(entry);
    if (hostWithPort !== null) {
      hostname = hostWithPort[1] ?? '';
      entryPort = parseHostPort(hostWithPort[2]);
    }
    const asciiHostname = domainToASCII(hostname);
    if (asciiHostname.length === 0 || !/^[a-z\d._-]+$/iu.test(asciiHostname)) {
      throw new TypeError('MongoDB host "' + entry + '" is invalid.');
    }
    hostname = asciiHostname;
  }

  if (entryPort !== null && connectionPort !== null) {
    throw new TypeError('Set the MongoDB port either in the host or in the connection port field.');
  }
  const port = entryPort ?? connectionPort;
  if (srv && (port !== null || isIP(hostname.replace(/^\[|\]$/gu, '')) !== 0)) {
    throw new TypeError('MongoDB SRV connections require a DNS hostname without a port.');
  }
  return hostname + (port === null ? '' : ':' + port);
}

function parseHostPort(value: string | undefined): number | null {
  if (value === undefined) {
    return null;
  }
  const port = Number(value);
  if (!Number.isSafeInteger(port) || port < 1 || port > 65_535) {
    throw new RangeError('MongoDB host port must be between 1 and 65535.');
  }
  return port;
}

function parseMongoSchema(schema: string | null): {
  readonly database: string | null;
  readonly queryParams: URLSearchParams;
} {
  const value = schema?.trim() ?? '';
  if (value.length === 0) {
    return { database: null, queryParams: new URLSearchParams() };
  }
  const separator = value.indexOf('?');
  const database = separator === -1 ? value : value.slice(0, separator);
  const query = separator === -1 ? '' : value.slice(separator + 1);
  if (database.includes('/') || database.includes('\u0000')) {
    throw new TypeError('MongoDB database name must not contain a slash or null character.');
  }
  return {
    database: database.length === 0 ? null : database,
    queryParams: new URLSearchParams(query),
  };
}

function resolveDatabaseName(databaseName: string | null | undefined, schema: string | null): string {
  const name = databaseName ?? parseMongoSchema(schema).database;
  if (name === null || name.trim().length === 0) {
    throw new TypeError('Set a MongoDB database name on the hook or connection.');
  }
  if (name.includes('/') || name.includes('\u0000')) {
    throw new TypeError('MongoDB database name must not contain a slash or null character.');
  }
  return name;
}

function readMongoClientOptions(
  extra: Readonly<Record<string, unknown>>,
  hookOptions: MongoClientOptions,
  connectionTimeoutMs?: number,
  timeoutCapMs?: number,
): MongoClientOptions {
  const driverOptions: Record<string, unknown> = { ...extra };
  const srv = booleanExtra(extra, 'srv', false);
  const sslValue = optionalBooleanExtra(extra, 'ssl');
  const tlsValue = optionalBooleanExtra(extra, 'tls');
  const allowInsecure = booleanExtra(extra, 'allow_insecure', false);
  delete driverOptions.srv;
  delete driverOptions.ssl;
  delete driverOptions.allow_insecure;

  if (sslValue !== undefined && tlsValue !== undefined && sslValue !== tlsValue) {
    throw new TypeError('MongoDB connection extras ssl and tls must have the same value.');
  }
  const tls = tlsValue ?? sslValue;
  const effectiveTls = hookOptions.tls ?? tls ?? (srv ? true : undefined);
  if (allowInsecure && effectiveTls !== true) {
    throw new TypeError('MongoDB allow_insecure requires TLS through ssl, tls, SRV, or clientOptions.');
  }
  if (tls !== undefined) {
    driverOptions.tls = tls;
  }
  if (allowInsecure) {
    if (driverOptions.tlsAllowInvalidCertificates !== undefined) {
      throw new TypeError('Set MongoDB certificate validation in either allow_insecure or tlsAllowInvalidCertificates.');
    }
    driverOptions.tlsAllowInvalidCertificates = true;
  }
  const options = {
    ...driverOptions,
    ...hookOptions,
  } as MongoClientOptions;
  if (connectionTimeoutMs !== undefined) {
    options.serverSelectionTimeoutMS = connectionTimeoutMs;
  }
  if (timeoutCapMs !== undefined) {
    const configuredTimeout = options.serverSelectionTimeoutMS;
    const boundedTimeout = typeof configuredTimeout === 'number' && configuredTimeout > 0
      ? Math.min(configuredTimeout, timeoutCapMs)
      : timeoutCapMs;
    options.serverSelectionTimeoutMS = boundedTimeout;
  }
  return options;
}

function optionalBooleanExtra(
  extra: Readonly<Record<string, unknown>>,
  key: string,
): boolean | undefined {
  const value = extra[key];
  if (value === undefined || value === null) {
    return undefined;
  }
  if (typeof value === 'boolean') {
    return value;
  }
  if (typeof value === 'string') {
    if (value.toLowerCase() === 'true') return true;
    if (value.toLowerCase() === 'false') return false;
  }
  throw new TypeError('MongoDB connection extra "' + key + '" must be a boolean.');
}

function booleanExtra(
  extra: Readonly<Record<string, unknown>>,
  key: string,
  fallback: boolean,
): boolean {
  return optionalBooleanExtra(extra, key) ?? fallback;
}

function validateName(value: string, label: string): void {
  if (typeof value !== 'string' || value.trim().length === 0 || value.includes('\u0000')) {
    throw new TypeError(label + ' must be a non-empty string.');
  }
}

function validateAction(action: unknown, label: string): void {
  if (typeof action !== 'function') {
    throw new TypeError(label + ' must be a function.');
  }
}
