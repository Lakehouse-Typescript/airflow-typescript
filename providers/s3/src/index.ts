import {
  DeleteObjectCommand,
  GetObjectCommand,
  HeadObjectCommand,
  ListObjectsV2Command,
  PutObjectCommand,
  S3Client,
} from '@aws-sdk/client-s3';
import type {
  DeleteObjectCommandOutput,
  GetObjectCommandOutput,
  HeadObjectCommandOutput,
  PutObjectCommandInput,
  PutObjectCommandOutput,
} from '@aws-sdk/client-s3';
import { createAwsClientOptions, awsConnectionTestProvider, DEFAULT_AWS_CONN_ID } from 'airflow-typescript-provider-aws';
import { getClient } from 'airflow-typescript';
import type { ConnectionProvider } from 'airflow-typescript';

export { awsConnectionTestProvider };

export interface S3HookOptions {
  readonly awsConnId?: string;
  readonly regionName?: string;
  readonly bucketName?: string;
}

export interface S3ListOptions {
  readonly prefix?: string;
}

interface S3Runtime {
  readonly client: S3Client;
  readonly bucketName: string | null;
}

export class S3Hook {
  readonly awsConnId: string;
  readonly regionName: string | null;
  readonly bucketName: string | null;
  #runtimePromise: Promise<S3Runtime> | null = null;

  constructor(options: S3HookOptions = {}) {
    const awsConnId = options.awsConnId ?? DEFAULT_AWS_CONN_ID;
    if (typeof awsConnId !== 'string' || awsConnId.trim().length === 0 || awsConnId.length > 250) {
      throw new TypeError('AWS connection ID must contain 1 through 250 characters.');
    }
    if (options.regionName !== undefined &&
        (typeof options.regionName !== 'string' || options.regionName.trim().length === 0)) {
      throw new TypeError('AWS region name must be a non-empty string.');
    }
    if (options.bucketName !== undefined &&
        (typeof options.bucketName !== 'string' || options.bucketName.trim().length === 0)) {
      throw new TypeError('S3 bucket name must be a non-empty string.');
    }
    this.awsConnId = awsConnId;
    this.regionName = options.regionName ?? null;
    this.bucketName = options.bucketName ?? null;
    Object.freeze(this);
  }

  async getConnection(): Promise<S3Client> {
    return (await this.#getRuntime()).client;
  }

  async close(): Promise<void> {
    const pending = this.#runtimePromise;
    if (pending === null) {
      return;
    }
    const runtime = await pending.catch(() => null);
    if (this.#runtimePromise === pending) {
      this.#runtimePromise = null;
    }
    runtime?.client.destroy();
  }

  async getObject(key: string, bucketName?: string): Promise<GetObjectCommandOutput> {
    const runtime = await this.#getRuntime();
    return await runtime.client.send(new GetObjectCommand({
      Bucket: resolveBucketName(bucketName, runtime.bucketName),
      Key: validateObjectKey(key),
    }));
  }

  async readKey(key: string, bucketName?: string, encoding: BufferEncoding = 'utf8'): Promise<string> {
    const output = await this.getObject(key, bucketName);
    if (output.Body === undefined) {
      throw new Error(`S3 object "${key}" did not return a body.`);
    }
    return await output.Body.transformToString(encoding);
  }

  async putObject(
    key: string,
    body: NonNullable<PutObjectCommandInput['Body']>,
    bucketName?: string,
    options: Omit<PutObjectCommandInput, 'Bucket' | 'Key' | 'Body'> = {},
  ): Promise<PutObjectCommandOutput> {
    const runtime = await this.#getRuntime();
    return await runtime.client.send(new PutObjectCommand({
      ...options,
      Bucket: resolveBucketName(bucketName, runtime.bucketName),
      Key: validateObjectKey(key),
      Body: body,
    }));
  }

  async deleteObject(key: string, bucketName?: string): Promise<DeleteObjectCommandOutput> {
    const runtime = await this.#getRuntime();
    return await runtime.client.send(new DeleteObjectCommand({
      Bucket: resolveBucketName(bucketName, runtime.bucketName),
      Key: validateObjectKey(key),
    }));
  }

  async headObject(key: string, bucketName?: string): Promise<HeadObjectCommandOutput> {
    const runtime = await this.#getRuntime();
    return await runtime.client.send(new HeadObjectCommand({
      Bucket: resolveBucketName(bucketName, runtime.bucketName),
      Key: validateObjectKey(key),
    }));
  }

  async checkForKey(key: string, bucketName?: string): Promise<boolean> {
    try {
      await this.headObject(key, bucketName);
      return true;
    } catch (error) {
      if (isNotFound(error)) {
        return false;
      }
      throw error;
    }
  }

  async listKeys(bucketName?: string, options: S3ListOptions = {}): Promise<readonly string[]> {
    if (options === null || typeof options !== 'object' || Array.isArray(options)) {
      throw new TypeError('S3 list options must be an object.');
    }
    if (options.prefix !== undefined && typeof options.prefix !== 'string') {
      throw new TypeError('S3 prefix must be a string.');
    }
    const runtime = await this.#getRuntime();
    const bucket = resolveBucketName(bucketName, runtime.bucketName);
    const keys: string[] = [];
    let continuationToken: string | undefined;
    do {
      const page = await runtime.client.send(new ListObjectsV2Command({
        Bucket: bucket,
        ...(options.prefix === undefined ? {} : { Prefix: options.prefix }),
        ...(continuationToken === undefined ? {} : { ContinuationToken: continuationToken }),
      }));
      for (const object of page.Contents ?? []) {
        if (object.Key !== undefined) {
          keys.push(object.Key);
        }
      }
      continuationToken = page.IsTruncated ? page.NextContinuationToken : undefined;
    } while (continuationToken !== undefined);
    return Object.freeze(keys);
  }

  async #getRuntime(): Promise<S3Runtime> {
    if (this.#runtimePromise !== null) {
      return await this.#runtimePromise;
    }
    let pending: Promise<S3Runtime>;
    pending = this.#createRuntime().catch((error: unknown) => {
      if (this.#runtimePromise === pending) {
        this.#runtimePromise = null;
      }
      throw error;
    });
    this.#runtimePromise = pending;
    return await pending;
  }

  async #createRuntime(): Promise<S3Runtime> {
    const connection = await getClient().getConnection(this.awsConnId) ?? {
      id: this.awsConnId,
      type: 'aws',
      host: null,
      schema: null,
      login: null,
      password: null,
      port: null,
      extra: null,
    };
    const bucketName = this.bucketName ?? readConfiguredBucket(connection.extra ?? {});
    const addressingStyle = readS3AddressingStyle(connection.extra ?? {});
    const client = new S3Client({
      ...createAwsClientOptions(connection, this.regionName),
      ...(addressingStyle === null ? {} : { forcePathStyle: addressingStyle === 'path' }),
    });
    return { client, bucketName };
  }
}

export const s3ConnectionProvider: ConnectionProvider = Object.freeze({
  name: 's3',
  airflowProvider: Object.freeze({
    packageName: 'airflow-typescript-provider-s3',
    name: 'Amazon S3',
    description: 'S3 hook for airflow-typescript.',
    version: '0.2.0',
    documentationUrl: null,
  }),
  defaultConnections: Object.freeze([
    Object.freeze({
      connectionId: DEFAULT_AWS_CONN_ID,
      connType: 'aws',
    }),
  ]),
  connectionTestProvider: awsConnectionTestProvider,
});

function readS3AddressingStyle(extra: Readonly<Record<string, unknown>>): 'path' | 'virtual' | null {
  const direct = extra.force_path_style;
  if (direct !== undefined && direct !== null) {
    if (typeof direct !== 'boolean') {
      throw new TypeError('AWS connection extra "force_path_style" must be a boolean.');
    }
    return direct ? 'path' : 'virtual';
  }
  const configKwargs = extra.config_kwargs;
  if (configKwargs === undefined || configKwargs === null) {
    return null;
  }
  if (!isRecord(configKwargs)) {
    throw new TypeError('AWS connection extra "config_kwargs" must be an object.');
  }
  const s3 = configKwargs.s3;
  if (s3 === undefined || s3 === null) {
    return null;
  }
  if (!isRecord(s3)) {
    throw new TypeError('AWS connection extra "config_kwargs.s3" must be an object.');
  }
  const style = s3.addressing_style;
  if (style === undefined || style === null) {
    return null;
  }
  if (style !== 'path' && style !== 'virtual') {
    throw new TypeError('AWS S3 addressing_style must be "path" or "virtual".');
  }
  return style;
}

function readConfiguredBucket(extra: Readonly<Record<string, unknown>>): string | null {
  const directBucket = stringExtra(extra, 'bucket_name');
  if (directBucket !== null) {
    return directBucket;
  }
  const serviceConfig = extra.service_config;
  if (serviceConfig === undefined || serviceConfig === null) {
    return null;
  }
  if (!isRecord(serviceConfig)) {
    throw new TypeError('AWS connection extra "service_config" must be an object.');
  }
  const s3 = serviceConfig.s3;
  if (s3 === undefined || s3 === null) {
    return null;
  }
  if (!isRecord(s3)) {
    throw new TypeError('AWS connection extra "service_config.s3" must be an object.');
  }
  return stringExtra(s3, 'bucket_name');
}

function resolveBucketName(bucketName: string | undefined, configuredBucket: string | null): string {
  const value = bucketName ?? configuredBucket;
  if (typeof value !== 'string' || value.trim().length === 0) {
    throw new TypeError('S3 bucket name is required.');
  }
  return value;
}

function validateObjectKey(key: string): string {
  if (typeof key !== 'string' || key.length === 0) {
    throw new TypeError('S3 object key must be a non-empty string.');
  }
  return key;
}

function isNotFound(error: unknown): boolean {
  if (!isRecord(error)) {
    return false;
  }
  return error.name === 'NotFound' ||
    (isRecord(error.$metadata) && error.$metadata.httpStatusCode === 404);
}

function stringExtra(extra: Readonly<Record<string, unknown>>, key: string): string | null {
  const value = extra[key];
  if (value === undefined || value === null) {
    return null;
  }
  if (typeof value !== 'string' || value.trim().length === 0) {
    throw new TypeError(`AWS connection extra "${key}" must be a non-empty string.`);
  }
  return value;
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}
