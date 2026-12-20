import {
  ChangeMessageVisibilityCommand, CreateQueueCommand, DeleteMessageCommand, GetQueueAttributesCommand,
  GetQueueUrlCommand, ReceiveMessageCommand, SendMessageCommand, SQSClient,
} from '@aws-sdk/client-sqs';
import type {
  ChangeMessageVisibilityCommandOutput, CreateQueueCommandOutput, DeleteMessageCommandOutput,
  GetQueueAttributesCommandInput, GetQueueAttributesCommandOutput, ReceiveMessageCommandInput,
  ReceiveMessageCommandOutput, SendMessageCommandInput, SendMessageCommandOutput,
} from '@aws-sdk/client-sqs';
import { getClient } from 'airflow-typescript';
import type { ConnectionProvider } from 'airflow-typescript';
import { createAwsClientOptions, DEFAULT_AWS_CONN_ID } from 'airflow-typescript-provider-aws';

export interface SqsHookOptions {
  readonly awsConnId?: string;
  readonly regionName?: string;
  readonly queueUrl?: string;
}

export type SqsSendOptions = Omit<SendMessageCommandInput, 'QueueUrl' | 'MessageBody'>;
export type SqsReceiveOptions = Omit<ReceiveMessageCommandInput, 'QueueUrl'>;

export class SqsHook {
  readonly awsConnId: string;
  readonly regionName: string | null;
  readonly queueUrl: string | null;
  #clientPromise: Promise<SQSClient> | null = null;

  constructor(options: SqsHookOptions = {}) {
    const awsConnId = options.awsConnId ?? DEFAULT_AWS_CONN_ID;
    validateString(awsConnId, 'AWS connection ID');
    if (awsConnId.length > 250) throw new TypeError('AWS connection ID must contain at most 250 characters.');
    if (options.regionName !== undefined) validateString(options.regionName, 'AWS region name');
    if (options.queueUrl !== undefined) validateQueueUrl(options.queueUrl);
    this.awsConnId = awsConnId;
    this.regionName = options.regionName ?? null;
    this.queueUrl = options.queueUrl ?? null;
    Object.freeze(this);
  }

  async getConnection(): Promise<SQSClient> {
    if (this.#clientPromise !== null) return await this.#clientPromise;
    let pending: Promise<SQSClient>;
    pending = this.#createClient().catch((error: unknown) => {
      if (this.#clientPromise === pending) this.#clientPromise = null;
      throw error;
    });
    this.#clientPromise = pending;
    return await pending;
  }

  async close(): Promise<void> {
    const pending = this.#clientPromise;
    if (pending === null) return;
    const client = await pending.catch(() => null);
    if (this.#clientPromise === pending) this.#clientPromise = null;
    client?.destroy();
  }

  async createQueue(name: string, attributes: Readonly<Record<string, string>> = {}): Promise<CreateQueueCommandOutput> {
    validateString(name, 'SQS queue name');
    if (attributes === null || typeof attributes !== 'object' || Array.isArray(attributes) ||
        Object.values(attributes).some((value) => typeof value !== 'string')) {
      throw new TypeError('SQS queue attributes must be a string record.');
    }
    return await (await this.getConnection()).send(new CreateQueueCommand({ QueueName: name, Attributes: { ...attributes } }));
  }

  async getQueueUrl(name: string): Promise<string> {
    validateString(name, 'SQS queue name');
    const result = await (await this.getConnection()).send(new GetQueueUrlCommand({ QueueName: name }));
    if (result.QueueUrl === undefined) throw new Error('SQS did not return a queue URL.');
    return result.QueueUrl;
  }

  async getQueueAttributes(
    names: GetQueueAttributesCommandInput['AttributeNames'], queueUrl?: string,
  ): Promise<GetQueueAttributesCommandOutput> {
    return await (await this.getConnection()).send(new GetQueueAttributesCommand({
      QueueUrl: this.#resolveQueueUrl(queueUrl), ...(names === undefined ? {} : { AttributeNames: names }),
    }));
  }

  async sendMessage(body: string, queueUrl?: string, options: SqsSendOptions = {}): Promise<SendMessageCommandOutput> {
    if (typeof body !== 'string' || body.length === 0) throw new TypeError('SQS message body must be a non-empty string.');
    const url = this.#resolveQueueUrl(queueUrl);
    return await (await this.getConnection()).send(new SendMessageCommand({ ...options, QueueUrl: url, MessageBody: body }));
  }

  async receiveMessages(queueUrl?: string, options: SqsReceiveOptions = {}): Promise<ReceiveMessageCommandOutput> {
    const url = this.#resolveQueueUrl(queueUrl);
    return await (await this.getConnection()).send(new ReceiveMessageCommand({ ...options, QueueUrl: url }));
  }

  async deleteMessage(receiptHandle: string, queueUrl?: string): Promise<DeleteMessageCommandOutput> {
    validateString(receiptHandle, 'SQS receipt handle');
    const url = this.#resolveQueueUrl(queueUrl);
    return await (await this.getConnection()).send(new DeleteMessageCommand({ QueueUrl: url, ReceiptHandle: receiptHandle }));
  }

  async changeMessageVisibility(
    receiptHandle: string, seconds: number, queueUrl?: string,
  ): Promise<ChangeMessageVisibilityCommandOutput> {
    validateString(receiptHandle, 'SQS receipt handle');
    if (!Number.isInteger(seconds) || seconds < 0 || seconds > 43_200) {
      throw new RangeError('SQS visibility timeout must be an integer from 0 through 43200 seconds.');
    }
    const url = this.#resolveQueueUrl(queueUrl);
    return await (await this.getConnection()).send(new ChangeMessageVisibilityCommand({
      QueueUrl: url, ReceiptHandle: receiptHandle, VisibilityTimeout: seconds,
    }));
  }

  #resolveQueueUrl(queueUrl?: string): string {
    const url = queueUrl ?? this.queueUrl;
    if (url === null) throw new TypeError('SQS queue URL is required.');
    return validateQueueUrl(url);
  }

  async #createClient(): Promise<SQSClient> {
    const connection = await getClient().getConnection(this.awsConnId) ?? {
      id: this.awsConnId, type: 'aws', host: null, schema: null, login: null, password: null, port: null, extra: null,
    };
    return new SQSClient(createAwsClientOptions(connection, this.regionName));
  }
}

export const sqsConnectionProvider: ConnectionProvider = Object.freeze({
  name: 'sqs',
  airflowProvider: Object.freeze({
    packageName: 'airflow-typescript-provider-sqs', name: 'Amazon SQS',
    description: 'SQS hook for airflow-typescript.', version: '0.1.0', documentationUrl: null,
  }),
});

function validateString(value: string, name: string): void {
  if (typeof value !== 'string' || value.trim().length === 0) throw new TypeError(`${name} must be a non-empty string.`);
}

function validateQueueUrl(value: string): string {
  validateString(value, 'SQS queue URL');
  let parsed: URL;
  try { parsed = new URL(value); } catch { throw new TypeError('SQS queue URL must be an HTTP or HTTPS URL.'); }
  if (parsed.protocol !== 'http:' && parsed.protocol !== 'https:') {
    throw new TypeError('SQS queue URL must be an HTTP or HTTPS URL.');
  }
  return value;
}
