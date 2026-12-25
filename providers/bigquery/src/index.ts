import { BigQuery } from '@google-cloud/bigquery';
import type { BigQueryOptions, Query, RowMetadata } from '@google-cloud/bigquery';
import {
  createGoogleCloudAuthClient,
  readGoogleCloudAuthConfiguration,
  readGoogleCloudImpersonationChain,
} from 'airflow-typescript-provider-gcp';
import { getClient } from 'airflow-typescript';
import type {
  ConnectionProvider,
  ConnectionResult,
  ConnectionTestProvider,
} from 'airflow-typescript';

export const DEFAULT_BIGQUERY_CONN_ID = 'google_cloud_bigquery_default';
const CONNECTION_TEST_TIMEOUT_MS = 10_000;

export type BigQueryHookQueryOptions = Omit<Query, 'query' | 'projectId'>;

export interface BigQueryHookOptions {
  readonly gcpConnId?: string;
  readonly projectId?: string;
  readonly quotaProjectId?: string;
  readonly impersonationChain?: string | readonly string[];
  readonly location?: string;
  readonly useLegacySql?: boolean;
  readonly clientOptions?: BigQueryOptions;
}

interface BigQueryRuntime {
  readonly client: BigQuery;
  readonly projectId: string | null;
  readonly location: string | null;
}

interface BigQueryAuthOverrides {
  readonly projectId: string | null;
  readonly quotaProjectId: string | null;
  readonly impersonationChain: readonly string[] | null;
}

export const bigqueryConnectionTestProvider: ConnectionTestProvider = Object.freeze({
  connectionTypes: Object.freeze(['gcpbigquery']),
  async testConnection(
    connection: ConnectionResult,
    options?: { readonly signal?: AbortSignal },
  ): Promise<string> {
    if (options?.signal?.aborted) {
      throw new Error('Google BigQuery connection test aborted.');
    }
    return await awaitConnectionCheck((async () => {
      const configuration = readGoogleCloudAuthConfiguration(connection);
      const authClient = await createGoogleCloudAuthClient(configuration);
      const extra = connection.extra ?? {};
      const location = stringExtra(extra, 'location');
      const serviceOptions = readBigQueryConnectionOptions(connection, {});
      const clientOptions = Object.assign({
        ...configuration.googleAuthOptions,
        ...serviceOptions,
        retryOptions: {
          ...serviceOptions.retryOptions,
          autoRetry: false,
          maxRetries: 0,
        },
        ...(location === null ? {} : { location }),
        ...(authClient === undefined ? {} : { authClient }),
      }, { timeout: CONNECTION_TEST_TIMEOUT_MS });
      const client = new BigQuery(clientOptions);
      await client.createQueryJob({
        query: 'SELECT 1',
        useLegacySql: false,
        dryRun: true,
        ...(location === null ? {} : { location }),
      });
      return 'Google BigQuery access verified with a Standard SQL dry run.';
    })(), options?.signal);
  },
});

export const bigqueryConnectionProvider: ConnectionProvider = Object.freeze({
  name: 'google_bigquery',
  airflowProvider: Object.freeze({
    packageName: 'airflow-typescript-provider-bigquery',
    name: 'Google BigQuery',
    description: 'Google BigQuery hook for airflow-typescript.',
    version: '0.2.0',
    documentationUrl: null,
  }),
  defaultConnections: Object.freeze([
    Object.freeze({
      connectionId: DEFAULT_BIGQUERY_CONN_ID,
      connType: 'gcpbigquery',
    }),
  ]),
  connectionTestProvider: bigqueryConnectionTestProvider,
});

export class BigQueryHook {
  readonly gcpConnId: string;
  readonly projectId: string | null;
  readonly quotaProjectId: string | null;
  readonly impersonationChain: readonly string[] | null;
  readonly location: string | null;
  readonly useLegacySql: boolean;
  readonly clientOptions: BigQueryOptions;
  #runtimePromise: Promise<BigQueryRuntime> | null = null;

  constructor(options: BigQueryHookOptions = {}) {
    const gcpConnId = options.gcpConnId ?? DEFAULT_BIGQUERY_CONN_ID;
    if (typeof gcpConnId !== 'string' || gcpConnId.trim().length === 0 || gcpConnId.length > 250) {
      throw new TypeError('Google Cloud connection ID must contain 1 through 250 characters.');
    }
    if (options.projectId !== undefined &&
        (typeof options.projectId !== 'string' || options.projectId.trim().length === 0)) {
      throw new TypeError('Google Cloud project ID must be a non-empty string.');
    }
    if (options.quotaProjectId !== undefined &&
        (typeof options.quotaProjectId !== 'string' || options.quotaProjectId.trim().length === 0)) {
      throw new TypeError('Google Cloud quota project ID must be a non-empty string.');
    }
    if (options.location !== undefined &&
        (typeof options.location !== 'string' || options.location.trim().length === 0)) {
      throw new TypeError('BigQuery location must be a non-empty string.');
    }
    if (options.useLegacySql !== undefined && typeof options.useLegacySql !== 'boolean') {
      throw new TypeError('BigQuery useLegacySql must be a boolean.');
    }
    if (options.impersonationChain !== undefined && options.impersonationChain !== null) {
      readGoogleCloudImpersonationChain(options.impersonationChain);
    }
    if (options.clientOptions !== undefined &&
        (options.clientOptions === null || typeof options.clientOptions !== 'object' ||
          Array.isArray(options.clientOptions))) {
      throw new TypeError('BigQuery client options must be an object.');
    }

    this.gcpConnId = gcpConnId;
    this.projectId = options.projectId ?? null;
    this.quotaProjectId = options.quotaProjectId ?? null;
    this.impersonationChain = options.impersonationChain === undefined || options.impersonationChain === null
      ? null
      : readGoogleCloudImpersonationChain(options.impersonationChain);
    this.location = options.location ?? null;
    this.useLegacySql = options.useLegacySql ?? false;
    this.clientOptions = Object.freeze({ ...(options.clientOptions ?? {}) });
    Object.freeze(this);
  }

  async getConnection(): Promise<BigQuery> {
    return (await this.#getRuntime()).client;
  }

  async close(): Promise<void> {
    const pending = this.#runtimePromise;
    this.#runtimePromise = null;
    await pending?.catch(() => undefined);
  }

  async query(sql: string, options: BigQueryHookQueryOptions = {}): Promise<readonly RowMetadata[]> {
    const runtime = await this.#getRuntime();
    const [rows] = await runtime.client.query(this.#queryOptions(sql, runtime.location, options));
    return rows;
  }

  async run(sql: string, options: BigQueryHookQueryOptions = {}): Promise<void> {
    const runtime = await this.#getRuntime();
    const [job] = await runtime.client.createQueryJob(this.#queryOptions(sql, runtime.location, options));
    let response = await job.getQueryResults({ maxResults: 0, autoPaginate: false });
    while (true) {
      const apiResponse = response[2];
      if (apiResponse === undefined) {
        throw new Error('BigQuery query did not return its job status.');
      }
      if (apiResponse.jobComplete !== false) {
        break;
      }
      const nextQuery = response[1];
      if (nextQuery === null || nextQuery === undefined) {
        throw new Error('BigQuery query did not return a continuation while still running.');
      }
      response = await job.getQueryResults({ ...nextQuery, maxResults: 0, autoPaginate: false });
    }
    const metadata = await job.getMetadata();
    const error = metadata[0].status?.errorResult;
    if (error !== undefined) {
      throw new Error(error.message ?? 'BigQuery query failed.');
    }
  }

  async getRecords(sql: string, options: BigQueryHookQueryOptions = {}): Promise<readonly RowMetadata[]> {
    return await this.query(sql, options);
  }

  async getFirst(sql: string, options: BigQueryHookQueryOptions = {}): Promise<RowMetadata | null> {
    const rows = await this.query(sql, { ...options, maxResults: options.maxResults ?? 1 });
    return rows[0] ?? null;
  }

  async #getRuntime(): Promise<BigQueryRuntime> {
    if (this.#runtimePromise !== null) {
      return await this.#runtimePromise;
    }
    let pending: Promise<BigQueryRuntime>;
    pending = this.#createRuntime().catch((error: unknown) => {
      if (this.#runtimePromise === pending) {
        this.#runtimePromise = null;
      }
      throw error;
    });
    this.#runtimePromise = pending;
    return await pending;
  }

  async #createRuntime(): Promise<BigQueryRuntime> {
    const connection = await getClient().getConnection(this.gcpConnId) ?? {
      id: this.gcpConnId,
      type: 'gcpbigquery',
      host: null,
      schema: null,
      login: null,
      password: null,
      port: null,
      extra: null,
    };
    const configuration = readGoogleCloudAuthConfiguration(
      connection,
      {
        projectId: this.projectId,
        quotaProjectId: this.quotaProjectId,
        impersonationChain: this.impersonationChain,
      },
      this.clientOptions,
      this.clientOptions.authClient !== undefined,
    );
    const authClient = await createGoogleCloudAuthClient(configuration);
    const extra = connection.extra ?? {};
    const location = this.clientOptions.location ?? this.location ?? stringExtra(extra, 'location');
    const serviceOptions = readBigQueryConnectionOptions(connection, this.clientOptions);
    const client = new BigQuery({
      ...configuration.googleAuthOptions,
      ...serviceOptions,
      ...(location === null ? {} : { location }),
      ...this.clientOptions,
      ...(authClient === undefined ? {} : { authClient }),
    });
    return {
      client,
      projectId: configuration.projectId,
      location,
    };
  }

  #queryOptions(
    sql: string,
    location: string | null,
    options: BigQueryHookQueryOptions,
  ): Query {
    if (typeof sql !== 'string' || sql.trim().length === 0 || sql.includes('\u0000')) {
      throw new TypeError('BigQuery SQL must be a non-empty string.');
    }
    if (options === null || typeof options !== 'object' || Array.isArray(options)) {
      throw new TypeError('BigQuery query options must be an object.');
    }
    return {
      query: sql,
      useLegacySql: this.useLegacySql,
      ...(location === null ? {} : { location }),
      ...options,
    };
  }
}

async function awaitConnectionCheck<T>(operation: Promise<T>, signal?: AbortSignal): Promise<T> {
  if (signal?.aborted) {
    throw new Error('Google BigQuery connection test aborted.');
  }
  let timeout: ReturnType<typeof setTimeout> | undefined;
  let removeAbortListener: (() => void) | undefined;
  const timeoutPromise = new Promise<never>((_resolve, reject) => {
    timeout = setTimeout(() => reject(new Error('Google BigQuery connection test timed out.')), CONNECTION_TEST_TIMEOUT_MS);
  });
  const abortPromise = signal === undefined
    ? null
    : new Promise<never>((_resolve, reject) => {
      const abort = (): void => reject(new Error('Google BigQuery connection test aborted.'));
      signal.addEventListener('abort', abort, { once: true });
      removeAbortListener = () => signal.removeEventListener('abort', abort);
      if (signal.aborted) {
        abort();
      }
    });
  try {
    return await Promise.race(
      abortPromise === null ? [operation, timeoutPromise] : [operation, timeoutPromise, abortPromise],
    );
  } finally {
    if (timeout !== undefined) {
      clearTimeout(timeout);
    }
    removeAbortListener?.();
  }
}

function stringExtra(extra: Readonly<Record<string, unknown>>, key: string): string | null {
  const value = extra[key];
  if (value === undefined || value === null || value === '') {
    return null;
  }
  if (typeof value !== 'string' || value.trim().length === 0) {
    throw new TypeError('Google Cloud connection extra "' + key + '" must be a non-empty string.');
  }
  return value;
}

function readBigQueryConnectionOptions(
  connection: ConnectionResult,
  nativeOptions: BigQueryOptions,
): Pick<BigQueryOptions, 'apiEndpoint' | 'maxRetries' | 'retryOptions'> {
  const extra = connection.extra ?? {};
  const retries = readRetryCount(extra.num_retries);
  const retryOptions = readRecordExtra(extra, 'retry_options') as BigQueryOptions['retryOptions'] | null;
  const apiEndpoint = nativeOptions.apiEndpoint ??
    stringExtra(extra, 'api_endpoint') ?? stringExtra(extra, 'endpoint_url');
  const maxRetries = nativeOptions.maxRetries ?? retries;
  const effectiveRetryOptions = nativeOptions.retryOptions ?? retryOptions;
  return {
    ...(apiEndpoint === null ? {} : { apiEndpoint }),
    ...(maxRetries === null ? {} : { maxRetries }),
    ...(effectiveRetryOptions === null || effectiveRetryOptions === undefined
      ? {}
      : { retryOptions: effectiveRetryOptions }),
  };
}

function readRetryCount(value: unknown): number | null {
  if (value === undefined || value === null || value === '') {
    return null;
  }
  const retries = typeof value === 'number'
    ? value
    : typeof value === 'string' && /^\d+$/u.test(value)
      ? Number(value)
      : Number.NaN;
  if (!Number.isSafeInteger(retries) || retries < 0) {
    throw new TypeError('Google Cloud connection extra "num_retries" must be a non-negative integer.');
  }
  return retries;
}

function readRecordExtra(
  extra: Readonly<Record<string, unknown>>,
  key: string,
): Readonly<Record<string, unknown>> | null {
  const value = extra[key];
  if (value === undefined || value === null) {
    return null;
  }
  if (typeof value !== 'object' || Array.isArray(value)) {
    throw new TypeError('Google Cloud connection extra "' + key + '" must be an object.');
  }
  const prototype = Object.getPrototypeOf(value);
  if (prototype !== Object.prototype && prototype !== null) {
    throw new TypeError('Google Cloud connection extra "' + key + '" must be an object.');
  }
  return value as Readonly<Record<string, unknown>>;
}
