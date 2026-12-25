import { GetCallerIdentityCommand, STSClient } from '@aws-sdk/client-sts';
import type { ConnectionProvider, ConnectionResult, ConnectionTestProvider } from 'airflow-typescript';

export const DEFAULT_AWS_CONN_ID = 'aws_default';
const CONNECTION_TEST_TIMEOUT_MS = 10_000;

export interface AwsClientOptions {
  readonly region?: string;
  readonly credentials?: {
    readonly accessKeyId: string;
    readonly secretAccessKey: string;
    readonly sessionToken?: string;
  };
  readonly endpoint?: string;
}

export function createAwsClientOptions(connection: ConnectionResult, regionOverride: string | null = null): AwsClientOptions {
  if (connection.type.toLowerCase() !== 'aws') {
    throw new TypeError(`Connection "${connection.id}" has type "${connection.type}"; an AWS connection is required.`);
  }
  const extra = connection.extra ?? {};
  const login = connection.login?.trim() ?? '';
  const password = connection.password ?? '';
  const sessionToken = stringExtra(extra, 'aws_session_token');
  if ((login.length === 0) !== (password.length === 0)) {
    throw new TypeError('AWS access key ID and secret access key must be provided together.');
  }
  if (login.length === 0 && sessionToken !== null) {
    throw new TypeError('AWS session token requires an access key ID and secret access key.');
  }
  const region = regionOverride ?? stringExtra(extra, 'region_name');
  const endpoint = stringExtra(extra, 'endpoint_url');
  return {
    ...(region === null ? {} : { region }),
    ...(login.length === 0 ? {} : {
      credentials: { accessKeyId: login, secretAccessKey: password, ...(sessionToken === null ? {} : { sessionToken }) },
    }),
    ...(endpoint === null ? {} : { endpoint: normalizeEndpoint(endpoint) }),
  };
}

export const awsConnectionTestProvider: ConnectionTestProvider = Object.freeze({
  connectionTypes: Object.freeze(['aws']),
  async testConnection(connection: ConnectionResult, options?: { readonly signal?: AbortSignal }): Promise<string> {
    if (options?.signal?.aborted) throw new Error('AWS connection test aborted.');
    const configuration = createAwsClientOptions(connection);
    const client = new STSClient({
      ...(configuration.region === undefined ? {} : { region: configuration.region }),
      ...(configuration.credentials === undefined ? {} : { credentials: configuration.credentials }),
    });
    const timeoutSignal = AbortSignal.timeout(CONNECTION_TEST_TIMEOUT_MS);
    const signal = options?.signal === undefined ? timeoutSignal : AbortSignal.any([options.signal, timeoutSignal]);
    try {
      await client.send(new GetCallerIdentityCommand({}), { abortSignal: signal });
      return 'AWS credentials connection test succeeded.';
    } finally {
      client.destroy();
    }
  },
});

export const awsConnectionProvider: ConnectionProvider = Object.freeze({
  name: 'aws',
  airflowProvider: Object.freeze({
    packageName: 'airflow-typescript-provider-aws',
    name: 'Amazon Web Services',
    description: 'Shared AWS connection support for airflow-typescript.',
    version: '0.2.0',
    documentationUrl: null,
  }),
  defaultConnections: Object.freeze([Object.freeze({ connectionId: DEFAULT_AWS_CONN_ID, connType: 'aws' })]),
  connectionTestProvider: awsConnectionTestProvider,
});

function stringExtra(extra: Readonly<Record<string, unknown>>, key: string): string | null {
  const value = extra[key];
  if (value === undefined || value === null) return null;
  if (typeof value !== 'string' || value.trim().length === 0) {
    throw new TypeError(`AWS connection extra "${key}" must be a non-empty string.`);
  }
  return value;
}

function normalizeEndpoint(endpoint: string): string {
  const value = endpoint.includes('://') ? endpoint : `https://${endpoint}`;
  let parsed: URL;
  try { parsed = new URL(value); } catch {
    throw new TypeError('AWS connection endpoint_url must be a valid URL.');
  }
  if (parsed.protocol !== 'http:' && parsed.protocol !== 'https:') {
    throw new TypeError('AWS connection endpoint_url must use HTTP or HTTPS.');
  }
  return parsed.toString().replace(/\/$/u, '');
}
