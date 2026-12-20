import { Client } from 'pg';
import type { ClientConfig } from 'pg';
import type { ConnectionResult } from './types.js';
import { collectTemplateSecrets } from './rendered-fields.js';

export interface ConnectionTestProvider {
  readonly connectionTypes: readonly string[];
  testConnection(
    connection: ConnectionResult,
    options?: { readonly signal?: AbortSignal },
  ): string | void | Promise<string | void>;
}

export interface ConnectionTestResponse {
  readonly status: boolean;
  readonly message: string;
}

export const builtInConnectionTestProviders: readonly ConnectionTestProvider[] = Object.freeze([
  Object.freeze({
    connectionTypes: Object.freeze(['postgres', 'postgresql']),
    testConnection: testPostgresConnection,
  }),
]);

export function createConnectionTestProviderMap(
  providers: readonly ConnectionTestProvider[] = [],
): ReadonlyMap<string, ConnectionTestProvider> {
  const byType = new Map<string, ConnectionTestProvider>();
  const customProvidersByType = new Map<string, ConnectionTestProvider>();
  const registerProvider = (provider: ConnectionTestProvider, isBuiltIn: boolean): void => {
    if (provider === null || typeof provider !== 'object') {
      throw new TypeError('Connection test providers must be objects.');
    }
    if (!Array.isArray(provider.connectionTypes) || provider.connectionTypes.length === 0 ||
        typeof provider.testConnection !== 'function') {
      throw new TypeError('Connection test providers must declare connection types and a test function.');
    }
    for (const connectionType of provider.connectionTypes) {
      if (typeof connectionType !== 'string' || connectionType.trim().length === 0) {
        throw new TypeError('Connection test provider types must not be empty.');
      }
      const normalizedType = connectionType.trim().toLowerCase();
      if (!isBuiltIn) {
        const previousProvider = customProvidersByType.get(normalizedType);
        if (previousProvider !== undefined && previousProvider !== provider) {
          throw new TypeError(
            `Connection test type "${connectionType.trim()}" is declared by more than one custom provider.`,
          );
        }
        customProvidersByType.set(normalizedType, provider);
      }
      byType.set(normalizedType, provider);
    }
  };
  for (const provider of builtInConnectionTestProviders) {
    registerProvider(provider, true);
  }
  for (const provider of providers) {
    registerProvider(provider, false);
  }
  return byType;
}

export async function testConnection(
  connection: ConnectionResult,
  providers: ReadonlyMap<string, ConnectionTestProvider>,
  signal?: AbortSignal,
): Promise<ConnectionTestResponse> {
  const provider = providers.get(connection.type.trim().toLowerCase());
  if (provider === undefined) {
    return Object.freeze({
      status: false,
      message: `Connection type "${connection.type}" does not provide a connection test.`,
    });
  }
  try {
    const providerMessage = await provider.testConnection(
      connection,
      signal === undefined ? undefined : { signal },
    );
    const message = providerMessage?.trim() || 'Connection test succeeded.';
    return Object.freeze({
      status: true,
      message: sanitizeConnectionTestMessage(connection, message),
    });
  } catch (error) {
    return Object.freeze({
      status: false,
      message: sanitizeConnectionTestMessage(
        connection,
        error instanceof Error ? error.message : String(error),
      ),
    });
  }
}

function sanitizeConnectionTestMessage(connection: ConnectionResult, message: string): string {
  const secrets = new Set<string>();
  if (connection.password !== null && connection.password.length > 0) {
    secrets.add(connection.password);
  }
  try {
    for (const secret of collectTemplateSecrets([], [{
      password: connection.password,
      extra: connection.extra,
    }])) {
      if (secret.length > 0) {
        secrets.add(secret);
      }
    }
  } catch {
    // Keep direct password masking even when connection-sensitive settings are invalid.
  }
  for (const secret of [...secrets].sort((left, right) => right.length - left.length)) {
    message = message.replaceAll(secret, '***');
  }
  return message;
}

async function testPostgresConnection(
  connection: ConnectionResult,
  options?: { readonly signal?: AbortSignal },
): Promise<string> {
  if (connection.host === null || connection.host.trim().length === 0) {
    throw new TypeError(`PostgreSQL connection "${connection.id}" requires a host.`);
  }
  const client = new Client(createPostgresClientConfig(connection));
  let endPromise: Promise<void> | null = null;
  const end = (): Promise<void> => {
    endPromise ??= client.end();
    return endPromise;
  };
  const abortConnection = (): void => {
    void end().catch(() => undefined);
  };
  options?.signal?.addEventListener('abort', abortConnection, { once: true });
  if (options?.signal?.aborted) {
    abortConnection();
  }
  try {
    if (options?.signal?.aborted) {
      throw new Error('Connection test aborted.');
    }
    await client.connect();
  } catch (error) {
    await end().catch(() => undefined);
    throw error;
  } finally {
    options?.signal?.removeEventListener('abort', abortConnection);
  }
  await end();
  return 'Connection test succeeded.';
}

function createPostgresClientConfig(connection: ConnectionResult): ClientConfig {
  const extra = connection.extra ?? {};
  const ssl = extra.ssl;
  const sslMode = readPostgresSslMode(extra);
  if (ssl !== undefined && ssl !== null && typeof ssl === 'object' && !Array.isArray(ssl) &&
      (sslMode !== null || ['sslcert', 'sslkey', 'sslrootcert'].some((key) => extra[key] !== undefined))) {
    throw new TypeError('PostgreSQL SSL extras must use either ssl options or sslmode and certificate paths.');
  }

  const uri = new URL('postgresql://localhost');
  uri.username = connection.login ?? '';
  if (connection.password !== null) {
    uri.password = connection.password;
  }
  const host = connection.host ?? 'localhost';
  if (host.startsWith('/')) {
    uri.searchParams.set('host', host);
  } else {
    uri.hostname = host;
  }
  if (connection.port !== null) {
    if (connection.port < 1 || connection.port > 65_535) {
      throw new RangeError('PostgreSQL port must be between 1 and 65535.');
    }
    uri.port = String(connection.port);
  }
  if (connection.schema !== null) {
    uri.pathname = `/${connection.schema}`;
  }

  for (const [key, value] of Object.entries(extra)) {
    if (value === null || value === undefined || typeof value === 'object') {
      continue;
    }
    if (key === 'sslmode' || key === 'uselibpqcompat') {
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

  const sslConfig = typeof ssl === 'boolean'
    ? ssl
    : isRecord(ssl)
      ? ssl as NonNullable<ClientConfig['ssl']>
      : undefined;
  return {
    connectionString: uri.toString(),
    ...(sslConfig === undefined ? {} : { ssl: sslConfig }),
    connectionTimeoutMillis: 10_000,
  };
}

function readPostgresSslMode(extra: Readonly<Record<string, unknown>>): string | null {
  const value = extra.sslmode;
  if (value === undefined || value === null) {
    return null;
  }
  if (typeof value !== 'string') {
    throw new TypeError('PostgreSQL connection extra "sslmode" must be a string.');
  }
  const mode = value.toLowerCase();
  if (!['allow', 'disable', 'prefer', 'require', 'verify-ca', 'verify-full'].includes(mode)) {
    throw new TypeError(`Unsupported PostgreSQL sslmode "${value}".`);
  }
  return mode;
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}
