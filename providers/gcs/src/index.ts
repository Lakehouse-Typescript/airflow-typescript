import { Storage } from '@google-cloud/storage';
import {
  createGoogleCloudAuthClient,
  DEFAULT_GCP_CONN_ID,
  readGoogleCloudAuthConfiguration,
  readGoogleCloudImpersonationChain,
} from 'airflow-typescript-provider-gcp';
import type {
  Bucket,
  CopyOptions,
  DownloadOptions,
  File,
  GetFilesOptions,
  SaveData,
  SaveOptions,
  StorageOptions,
  UploadOptions,
} from '@google-cloud/storage';
import { getClient } from 'airflow-typescript';
import type {
  ConnectionProvider,
  ConnectionResult,
  ConnectionTestProvider,
} from 'airflow-typescript';

export { DEFAULT_GCP_CONN_ID } from 'airflow-typescript-provider-gcp';
const CONNECTION_TEST_TIMEOUT_MS = 10_000;

export interface GcsHookOptions {
  readonly gcpConnId?: string;
  readonly projectId?: string;
  readonly quotaProjectId?: string;
  readonly impersonationChain?: string | readonly string[];
  readonly bucketName?: string;
  readonly clientOptions?: StorageOptions;
  readonly requestTimeoutMs?: number;
}

export interface GcsListOptions extends Omit<GetFilesOptions, 'autoPaginate'> {}

export interface GcsUploadFileOptions extends Omit<UploadOptions, 'destination'> {}

export interface GcsDownloadFileOptions extends Omit<DownloadOptions, 'destination'> {}

interface GcsRuntime {
  readonly storage: Storage;
  readonly bucketName: string | null;
}

interface GcsConfiguration {
  readonly storageOptions: StorageOptions;
  readonly bucketName: string | null;
  readonly googleCloudAuth: ReturnType<typeof readGoogleCloudAuthConfiguration>;
}

interface GcsConfigurationOverrides {
  readonly projectId: string | null;
  readonly quotaProjectId: string | null;
  readonly impersonationChain: readonly string[] | null;
}

export const gcsConnectionTestProvider: ConnectionTestProvider = Object.freeze({
  connectionTypes: Object.freeze(['google_cloud_platform', 'google-cloud-platform']),
  async testConnection(
    connection: ConnectionResult,
    options?: { readonly signal?: AbortSignal },
  ): Promise<string> {
    const signal = options?.signal;
    if (signal?.aborted) {
      throw new Error('Google Cloud Storage connection test aborted.');
    }
    const configuration = readGcsConfiguration(
      connection,
      { projectId: null, quotaProjectId: null, impersonationChain: null },
      {},
      CONNECTION_TEST_TIMEOUT_MS,
    );
    return await awaitConnectionCheck((async () => {
      const storageOptions = await createGcsStorageOptions(configuration);
      const storage = new Storage({
        ...storageOptions,
        timeout: CONNECTION_TEST_TIMEOUT_MS,
        retryOptions: {
          ...storageOptions.retryOptions,
          autoRetry: false,
          maxRetries: 0,
          totalTimeout: CONNECTION_TEST_TIMEOUT_MS / 1000,
        },
      });
      if (configuration.bucketName !== null) {
        await storage.bucket(configuration.bucketName).getMetadata();
        return 'Google Cloud Storage access verified for bucket "' + configuration.bucketName + '".';
      }
      if (configuration.storageOptions.apiKey !== undefined) {
        throw new TypeError(
          'Set the Google Cloud connection extra "bucket_name" to test access with an API key.',
        );
      }
      const accessToken = await storage.storageTransport.authClient.getAccessToken();
      if (typeof accessToken !== 'string' || accessToken.length === 0) {
        throw new Error('Google Cloud credentials did not provide an access token.');
      }
      return 'Google Cloud credentials are available.';
    })(), signal);
  },
});

export const gcsConnectionProvider: ConnectionProvider = Object.freeze({
  name: 'google_cloud_storage',
  airflowProvider: Object.freeze({
    packageName: 'airflow-typescript-provider-gcs',
    name: 'Google Cloud Storage',
    description: 'Google Cloud Storage hook for airflow-typescript.',
    version: '0.1.0',
    documentationUrl: null,
  }),
  defaultConnections: Object.freeze([
    Object.freeze({
      connectionId: DEFAULT_GCP_CONN_ID,
      connType: 'google_cloud_platform',
    }),
  ]),
  connectionTestProvider: gcsConnectionTestProvider,
});

export class GCSHook {
  readonly gcpConnId: string;
  readonly projectId: string | null;
  readonly quotaProjectId: string | null;
  readonly impersonationChain: readonly string[] | null;
  readonly bucketName: string | null;
  readonly clientOptions: StorageOptions;
  readonly requestTimeoutMs: number | null;
  #runtimePromise: Promise<GcsRuntime> | null = null;

  constructor(options: GcsHookOptions = {}) {
    const gcpConnId = options.gcpConnId ?? DEFAULT_GCP_CONN_ID;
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
    if (options.bucketName !== undefined &&
        (typeof options.bucketName !== 'string' || options.bucketName.trim().length === 0)) {
      throw new TypeError('Google Cloud Storage bucket name must be a non-empty string.');
    }
    if (options.clientOptions !== undefined &&
        (options.clientOptions === null || typeof options.clientOptions !== 'object' ||
          Array.isArray(options.clientOptions))) {
      throw new TypeError('Google Cloud Storage client options must be an object.');
    }
    if (options.requestTimeoutMs !== undefined &&
        (!Number.isSafeInteger(options.requestTimeoutMs) || options.requestTimeoutMs < 1)) {
      throw new RangeError('Google Cloud Storage request timeout must be a positive safe integer.');
    }

    this.gcpConnId = gcpConnId;
    this.projectId = options.projectId ?? null;
    this.quotaProjectId = options.quotaProjectId ?? null;
    this.impersonationChain = options.impersonationChain === undefined
      ? null
      : readGoogleCloudImpersonationChain(options.impersonationChain);
    this.bucketName = options.bucketName ?? null;
    this.clientOptions = Object.freeze({ ...(options.clientOptions ?? {}) });
    this.requestTimeoutMs = options.requestTimeoutMs ?? null;
    Object.freeze(this);
  }

  async getConnection(): Promise<Storage> {
    return (await this.#getRuntime()).storage;
  }

  async close(): Promise<void> {
    const pending = this.#runtimePromise;
    this.#runtimePromise = null;
    await pending?.catch(() => undefined);
  }

  async getBucket(bucketName?: string): Promise<Bucket> {
    const runtime = await this.#getRuntime();
    return runtime.storage.bucket(resolveBucketName(bucketName, runtime.bucketName));
  }

  async getObject(objectName: string, bucketName?: string): Promise<File> {
    validateObjectName(objectName);
    return (await this.getBucket(bucketName)).file(objectName);
  }

  async upload(
    objectName: string,
    data: SaveData,
    bucketName?: string,
    options: SaveOptions = {},
  ): Promise<void> {
    validateObjectName(objectName);
    await (await this.getBucket(bucketName)).file(objectName).save(data, options);
  }

  async writeKey(
    objectName: string,
    data: SaveData,
    bucketName?: string,
    options: SaveOptions = {},
  ): Promise<void> {
    await this.upload(objectName, data, bucketName, options);
  }

  async uploadFile(
    localPath: string,
    objectName: string,
    bucketName?: string,
    options: GcsUploadFileOptions = {},
  ): Promise<File> {
    validateName(localPath, 'Google Cloud Storage local file path');
    validateObjectName(objectName);
    const [file] = await (await this.getBucket(bucketName)).upload(localPath, {
      ...options,
      destination: objectName,
    });
    return file;
  }

  async download(
    objectName: string,
    bucketName?: string,
    options: Omit<DownloadOptions, 'destination'> = {},
  ): Promise<Buffer> {
    validateObjectName(objectName);
    const [data] = await (await this.getBucket(bucketName)).file(objectName).download(options);
    return data;
  }

  async readKey(
    objectName: string,
    bucketName?: string,
    encoding: BufferEncoding = 'utf8',
  ): Promise<string> {
    return (await this.download(objectName, bucketName)).toString(encoding);
  }

  async downloadFile(
    objectName: string,
    localPath: string,
    bucketName?: string,
    options: GcsDownloadFileOptions = {},
  ): Promise<void> {
    validateObjectName(objectName);
    validateName(localPath, 'Google Cloud Storage local file path');
    await (await this.getBucket(bucketName)).file(objectName).download({
      ...options,
      destination: localPath,
    });
  }

  async exists(objectName: string, bucketName?: string): Promise<boolean> {
    validateObjectName(objectName);
    const [exists] = await (await this.getBucket(bucketName)).file(objectName).exists();
    return exists;
  }

  async checkForKey(objectName: string, bucketName?: string): Promise<boolean> {
    return await this.exists(objectName, bucketName);
  }

  async deleteObject(objectName: string, bucketName?: string): Promise<void> {
    validateObjectName(objectName);
    await (await this.getBucket(bucketName)).file(objectName).delete();
  }

  async listKeys(bucketName?: string, options: GcsListOptions = {}): Promise<readonly string[]> {
    if (options === null || typeof options !== 'object' || Array.isArray(options)) {
      throw new TypeError('Google Cloud Storage list options must be an object.');
    }
    const [files] = await (await this.getBucket(bucketName)).getFiles({
      ...options,
      autoPaginate: true,
    });
    return Object.freeze(files.map((file) => file.name));
  }

  async copy(
    sourceObjectName: string,
    destinationObjectName: string,
    sourceBucketName?: string,
    destinationBucketName?: string,
    options: CopyOptions = {},
  ): Promise<File> {
    validateObjectName(sourceObjectName);
    validateObjectName(destinationObjectName);
    const runtime = await this.#getRuntime();
    const sourceBucket = resolveBucketName(sourceBucketName, runtime.bucketName);
    const destinationBucket = resolveBucketName(
      destinationBucketName ?? sourceBucketName,
      runtime.bucketName,
    );
    const [file] = await runtime.storage
      .bucket(sourceBucket)
      .file(sourceObjectName)
      .copy(runtime.storage.bucket(destinationBucket).file(destinationObjectName), options);
    return file;
  }

  async #getRuntime(): Promise<GcsRuntime> {
    if (this.#runtimePromise !== null) {
      return await this.#runtimePromise;
    }
    let pending: Promise<GcsRuntime>;
    pending = this.#createRuntime().catch((error: unknown) => {
      if (this.#runtimePromise === pending) {
        this.#runtimePromise = null;
      }
      throw error;
    });
    this.#runtimePromise = pending;
    return await pending;
  }

  async #createRuntime(): Promise<GcsRuntime> {
    const connection = await getClient().getConnection(this.gcpConnId) ?? {
      id: this.gcpConnId,
      type: 'google_cloud_platform',
      host: null,
      schema: null,
      login: null,
      password: null,
      port: null,
      extra: null,
    };
    const configuration = readGcsConfiguration(
      connection,
      {
        projectId: this.projectId,
        quotaProjectId: this.quotaProjectId,
        impersonationChain: this.impersonationChain,
      },
      this.clientOptions,
      this.requestTimeoutMs ?? undefined,
    );
    return {
      storage: new Storage(await createGcsStorageOptions(configuration)),
      bucketName: this.bucketName ?? configuration.bucketName,
    };
  }
}

function readGcsConfiguration(
  connection: ConnectionResult,
  overrides: GcsConfigurationOverrides,
  clientOptions: StorageOptions,
  requestTimeoutMs?: number,
): GcsConfiguration {
  const extra = connection.extra ?? {};
  const googleCloudAuth = readGoogleCloudAuthConfiguration(
    connection,
    overrides,
    clientOptions,
    clientOptions.authClient !== undefined,
  );
  const retries = readRetryCount(extra.num_retries);
  const endpoint = stringExtra(extra, 'api_endpoint') ?? stringExtra(extra, 'endpoint_url');
  const extraRetryOptions = readRecordExtra(extra, 'retry_options') as StorageOptions['retryOptions'] | null;
  const retryOptions = clientOptions.retryOptions ?? {
    ...(extraRetryOptions ?? {}),
    ...(retries === null ? {} : { maxRetries: retries }),
  };
  const storageOptions: StorageOptions = {
    ...googleCloudAuth.googleAuthOptions,
    ...(endpoint === null ? {} : { apiEndpoint: endpoint }),
    ...(Object.keys(retryOptions).length === 0 ? {} : { retryOptions }),
    ...(requestTimeoutMs === undefined ? {} : { timeout: requestTimeoutMs }),
    ...clientOptions,
  };
  const bucketName = stringExtra(extra, 'bucket_name') ?? stringExtra(extra, 'bucket');
  return { storageOptions, bucketName, googleCloudAuth };
}

async function createGcsStorageOptions(configuration: GcsConfiguration): Promise<StorageOptions> {
  const { storageOptions, googleCloudAuth } = configuration;
  if (storageOptions.authClient !== undefined) {
    return storageOptions;
  }
  const authClient = await createGoogleCloudAuthClient(googleCloudAuth);
  return authClient === undefined ? storageOptions : { ...storageOptions, authClient };
}

async function awaitConnectionCheck<T>(operation: Promise<T>, signal?: AbortSignal): Promise<T> {
  if (signal?.aborted) {
    throw new Error('Google Cloud Storage connection test aborted.');
  }
  let timeout: ReturnType<typeof setTimeout> | undefined;
  let removeAbortListener: (() => void) | undefined;
  const timeoutPromise = new Promise<never>((_resolve, reject) => {
    timeout = setTimeout(() => {
      reject(new Error('Google Cloud Storage connection test timed out.'));
    }, CONNECTION_TEST_TIMEOUT_MS);
  });
  const abortPromise = signal === undefined
    ? null
    : new Promise<never>((_resolve, reject) => {
      const abort = (): void => reject(new Error('Google Cloud Storage connection test aborted.'));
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
  if (!isRecord(value)) {
    throw new TypeError('Google Cloud connection extra "' + key + '" must be an object.');
  }
  return value;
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

function resolveBucketName(bucketName: string | undefined, configuredBucketName: string | null): string {
  const name = bucketName ?? configuredBucketName;
  if (name === null || name === undefined || name.trim().length === 0) {
    throw new TypeError('Set a Google Cloud Storage bucket name on the hook or method.');
  }
  return name;
}

function validateObjectName(objectName: string): void {
  validateName(objectName, 'Google Cloud Storage object name');
}

function validateName(value: string, label: string): void {
  if (typeof value !== 'string' || value.trim().length === 0 || value.includes('\u0000')) {
    throw new TypeError(label + ' must be a non-empty string.');
  }
}

function isRecord(value: unknown): value is Record<string, unknown> {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) {
    return false;
  }
  const prototype = Object.getPrototypeOf(value);
  return prototype === Object.prototype || prototype === null;
}
