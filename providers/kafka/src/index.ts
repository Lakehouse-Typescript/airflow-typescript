import { Admin, Consumer, Producer, stringDeserializers, stringSerializers } from '@platformatic/kafka';
import { getClient } from 'airflow-typescript';
import type { ConnectionProvider, ConnectionResult, ConnectionTestProvider } from 'airflow-typescript';
import type {
  AdminOptions,
  BaseOptions,
  Broker,
  CallbackWithPromise,
  ConsumeBatchOptions,
  ConsumeOptions,
  ConsumerOptions,
  MessagesBatch,
  MessagesStream,
  MessageToProduce,
  ProducerOptions,
  SASLOptions,
} from '@platformatic/kafka';
import type { ConnectionOptions as TLSConnectionOptions } from 'node:tls';

// The Kafka registry uses Node's fetch dispatcher. With lib.dom enabled,
// @types/node leaves RequestInit to the DOM, which omits that option.
type KafkaFetchOptions = typeof globalThis extends { onmessage: unknown }
  ? Pick<import('undici-types').RequestInit, 'dispatcher'>
  : {};

declare global {
  interface RequestInit extends KafkaFetchOptions {}
}

const DEFAULT_KAFKA_CONN_ID = 'kafka_default';
const DEFAULT_KAFKA_PORT = 9092;
const DEFAULT_CLIENT_ID = 'airflow-typescript';
const CONNECTION_TEST_TIMEOUT_MS = 10_000;

export type KafkaProducer = Producer<string, string, string, string>;
export type KafkaConsumer = Consumer<string, string, string, string>;
export type KafkaAdmin = Admin;
export type KafkaSendMessage = Omit<MessageToProduce<string, string, string, string>, 'topic'>;
export type KafkaProducerOptions = Omit<
  Partial<ProducerOptions<string, string, string, string>>,
  'clientId' | 'bootstrapBrokers'
>;
export type KafkaConsumerOptions = Omit<
  Partial<ConsumerOptions<string, string, string, string>>,
  'clientId' | 'bootstrapBrokers' | 'groupId'
>;
export type KafkaAdminOptions = Omit<Partial<AdminOptions>, 'clientId' | 'bootstrapBrokers'>;

export interface KafkaHookOptions {
  readonly kafkaConnId?: string;
  readonly clientId?: string;
  readonly connectionTimeoutMs?: number;
  readonly requestTimeoutMs?: number;
  readonly clientOptions?: Omit<Partial<BaseOptions>, 'clientId' | 'bootstrapBrokers'>;
}

type StreamOptions = ConsumeOptions<string, string, string, string>;
type BatchOptions = ConsumeBatchOptions<string, string, string, string>;
type Stream = MessagesStream<string, string, string, string>;
type BatchStream = MessagesStream<string, string, string, string, MessagesBatch<string, string, string, string>>;

// Platformatic restores group offsets when assigning partitions to a stream.
// Consumer constructor options do not control the stream's starting position.
class AirflowConsumer extends Consumer<string, string, string, string> {
  override consume(options: BatchOptions, callback: CallbackWithPromise<BatchStream>): void;
  override consume(options: BatchOptions): Promise<BatchStream>;
  override consume(options: StreamOptions, callback: CallbackWithPromise<Stream>): void;
  override consume(options: StreamOptions): Promise<Stream>;
  override consume(
    options: StreamOptions,
    callback?: CallbackWithPromise<Stream> | CallbackWithPromise<BatchStream>,
  ): Promise<Stream | BatchStream> | void {
    const stream = {
      ...options,
      mode: options.mode ?? 'committed',
      fallbackMode: options.fallbackMode ?? 'earliest',
    };
    if (callback) return super.consume(stream, callback as CallbackWithPromise<Stream>);
    return super.consume(stream);
  }
}

export class KafkaHook {
  readonly kafkaConnId: string;
  readonly clientId: string | null;
  readonly connectionTimeoutMs: number | null;
  readonly requestTimeoutMs: number | null;
  readonly #clientOptions: KafkaHookOptions['clientOptions'];

  constructor(options: KafkaHookOptions = {}) {
    const kafkaConnId = options.kafkaConnId ?? DEFAULT_KAFKA_CONN_ID;
    validateString(kafkaConnId, 'Kafka connection ID');
    if (kafkaConnId.length > 250) {
      throw new TypeError('Kafka connection ID must contain at most 250 characters.');
    }
    if (options.clientId !== undefined) validateString(options.clientId, 'Kafka client ID');
    validateTimeout(options.connectionTimeoutMs, 'Kafka connection timeout');
    validateTimeout(options.requestTimeoutMs, 'Kafka request timeout');
    if (options.clientOptions !== undefined &&
        (options.clientOptions === null || typeof options.clientOptions !== 'object' || Array.isArray(options.clientOptions))) {
      throw new TypeError('Kafka client options must be an object.');
    }

    this.kafkaConnId = kafkaConnId;
    this.clientId = options.clientId ?? null;
    this.connectionTimeoutMs = options.connectionTimeoutMs ?? null;
    this.requestTimeoutMs = options.requestTimeoutMs ?? null;
    this.#clientOptions = options.clientOptions === undefined
      ? undefined
      : Object.freeze({ ...options.clientOptions });
    Object.freeze(this);
  }

  async getConnection(): Promise<ConnectionResult> {
    return await getClient().getConnectionOrThrow(this.kafkaConnId);
  }

  async createProducer(options: KafkaProducerOptions = {}): Promise<KafkaProducer> {
    const connection = await this.getConnection();
    const { serializers, ...producerOptions } = options;
    return new Producer<string, string, string, string>({
      ...this.#createClientOptions(connection),
      ...producerOptions,
      serializers: { ...stringSerializers, ...serializers },
    });
  }

  async createConsumer(groupId: string, options: KafkaConsumerOptions = {}): Promise<KafkaConsumer> {
    validateString(groupId, 'Kafka consumer group ID');
    const connection = await this.getConnection();
    const { deserializers, ...consumerOptions } = options;
    return new AirflowConsumer({
      ...this.#createClientOptions(connection),
      groupId,
      ...consumerOptions,
      deserializers: { ...stringDeserializers, ...deserializers },
    });
  }

  async createAdmin(options: KafkaAdminOptions = {}): Promise<KafkaAdmin> {
    const connection = await this.getConnection();
    return new Admin({ ...this.#createClientOptions(connection), ...options });
  }

  async withProducer<T>(
    action: (producer: KafkaProducer) => Promise<T> | T,
    options: KafkaProducerOptions = {},
  ): Promise<T> {
    if (typeof action !== 'function') throw new TypeError('Kafka producer action must be a function.');
    const producer = await this.createProducer(options);
    return await withScopedClient(producer, action, () => producer.close(true), 'Kafka producer');
  }

  async withConsumer<T>(
    groupId: string,
    action: (consumer: KafkaConsumer) => Promise<T> | T,
    options: KafkaConsumerOptions = {},
  ): Promise<T> {
    if (typeof action !== 'function') throw new TypeError('Kafka consumer action must be a function.');
    const consumer = await this.createConsumer(groupId, options);
    return await withScopedClient(consumer, action, () => consumer.close(true), 'Kafka consumer');
  }

  async withAdmin<T>(
    action: (admin: KafkaAdmin) => Promise<T> | T,
    options: KafkaAdminOptions = {},
  ): Promise<T> {
    if (typeof action !== 'function') throw new TypeError('Kafka admin action must be a function.');
    const admin = await this.createAdmin(options);
    return await withScopedClient(admin, action, () => admin.close(), 'Kafka admin client');
  }

  async send(
    topic: string,
    messages: readonly KafkaSendMessage[],
    options: KafkaProducerOptions = {},
  ): Promise<Awaited<ReturnType<KafkaProducer['send']>>> {
    validateString(topic, 'Kafka topic');
    if (!Array.isArray(messages) || messages.length === 0) {
      throw new TypeError('Kafka messages must be a non-empty array.');
    }
    return await this.withProducer(
      (producer) => producer.send({ messages: messages.map((message) => ({ ...message, topic })) }),
      options,
    );
  }

  #createClientOptions(connection: ConnectionResult): BaseOptions {
    return createKafkaClientOptions(connection, {
      clientId: this.clientId,
      connectionTimeoutMs: this.connectionTimeoutMs,
      requestTimeoutMs: this.requestTimeoutMs,
      clientOptions: this.#clientOptions,
    });
  }
}

export const kafkaConnectionTestProvider: ConnectionTestProvider = Object.freeze({
  connectionTypes: Object.freeze(['kafka']),
  async testConnection(
    connection: ConnectionResult,
    options?: { readonly signal?: AbortSignal },
  ): Promise<string> {
    const signal = options?.signal;
    if (signal?.aborted) throw new Error('Kafka connection test aborted.');
    const admin = new Admin(createKafkaClientOptions(connection, {
      clientId: `${DEFAULT_CLIENT_ID}-connection-test`,
      connectionTimeoutMs: CONNECTION_TEST_TIMEOUT_MS,
      requestTimeoutMs: CONNECTION_TEST_TIMEOUT_MS,
      clientOptions: { retries: 0 },
    }));
    let rejectAbort: ((reason: Error) => void) | null = null;
    const abortPromise = signal === undefined
      ? null
      : new Promise<never>((_resolve, reject) => { rejectAbort = reject; });
    let closePromise: Promise<void> | null = null;
    const close = (): Promise<void> => closePromise ??= admin.close();
    const abort = (): void => {
      void close().catch(() => undefined);
      rejectAbort?.(new Error('Kafka connection test aborted.'));
    };
    signal?.addEventListener('abort', abort, { once: true });
    if (signal?.aborted) abort();
    let operationFailed = false;
    try {
      const metadata = admin.metadata({});
      if (abortPromise === null) await metadata;
      else await Promise.race([metadata, abortPromise]);
      return 'Kafka connection test succeeded.';
    } catch (error) {
      operationFailed = true;
      throw error;
    } finally {
      signal?.removeEventListener('abort', abort);
      try {
        await close();
      } catch (error) {
        if (!operationFailed) throw error;
      }
    }
  },
});

export const kafkaConnectionProvider: ConnectionProvider = Object.freeze({
  name: 'kafka',
  airflowProvider: Object.freeze({
    packageName: 'airflow-typescript-provider-kafka',
    name: 'Apache Kafka',
    description: 'Apache Kafka hooks for airflow-typescript.',
    version: '0.2.0',
    documentationUrl: null,
  }),
  defaultConnections: Object.freeze([
    Object.freeze({
      connectionId: DEFAULT_KAFKA_CONN_ID,
      connType: 'kafka',
      host: 'localhost',
      port: DEFAULT_KAFKA_PORT,
      extra: Object.freeze({ 'bootstrap.servers': 'localhost:9092' }),
    }),
  ]),
  connectionTestProvider: kafkaConnectionTestProvider,
});

interface KafkaClientOptionsInput {
  readonly clientId: string | null;
  readonly connectionTimeoutMs: number | null;
  readonly requestTimeoutMs: number | null;
  readonly clientOptions: KafkaHookOptions['clientOptions'];
}

function createKafkaClientOptions(connection: ConnectionResult, options: KafkaClientOptionsInput): BaseOptions {
  if (connection.type.toLowerCase() !== 'kafka') {
    throw new TypeError(`Connection "${connection.id}" has type "${connection.type}"; a Kafka connection is required.`);
  }
  const extra = connection.extra ?? {};
  const bootstrapBrokers = readBootstrapBrokers(connection, extra);
  const configuredClientId = readOptionalString(extra, ['client.id', 'client_id', 'clientId']);
  const securityProtocol = readOptionalString(extra, ['security.protocol', 'security_protocol'])?.toUpperCase() ?? null;
  if (securityProtocol !== null &&
      !['PLAINTEXT', 'SSL', 'SASL_PLAINTEXT', 'SASL_SSL'].includes(securityProtocol)) {
    throw new TypeError('Kafka security.protocol must be PLAINTEXT, SSL, SASL_PLAINTEXT, or SASL_SSL.');
  }

  const configuredSasl = options.clientOptions?.sasl ?? readSaslOptions(extra, connection);
  const usesSasl = securityProtocol?.startsWith('SASL_') ?? false;
  if (usesSasl && configuredSasl === undefined) {
    throw new TypeError('Kafka SASL security requires a mechanism and credentials.');
  }
  if (configuredSasl !== undefined && securityProtocol !== null && !usesSasl) {
    throw new TypeError('Kafka SASL options require a SASL security.protocol.');
  }
  if (configuredSasl !== undefined && securityProtocol === null) {
    throw new TypeError('Kafka SASL options require security.protocol to select the TLS policy.');
  }

  const tlsFromConnection = readTlsOptions(extra);
  const protocolUsesTls = securityProtocol === 'SSL' || securityProtocol === 'SASL_SSL';
  const protocolForbidsTls = securityProtocol === 'PLAINTEXT' || securityProtocol === 'SASL_PLAINTEXT';
  const configuredTls = options.clientOptions?.tls ?? options.clientOptions?.ssl ?? tlsFromConnection;
  if (protocolUsesTls && configuredTls === false) {
    throw new TypeError('Kafka security.protocol enables TLS but the connection ssl option disables it.');
  }
  if (protocolForbidsTls && configuredTls !== undefined && configuredTls !== false) {
    throw new TypeError('Kafka security.protocol disables TLS but TLS options are configured.');
  }
  const tls = configuredTls === false
    ? undefined
    : configuredTls ?? (protocolUsesTls ? {} : undefined);

  const connectionTimeoutMs = options.connectionTimeoutMs ??
    readOptionalTimeout(extra, ['connect.timeout.ms', 'connectTimeoutMs']);
  const requestTimeoutMs = options.requestTimeoutMs ??
    readOptionalTimeout(extra, ['request.timeout.ms', 'socket.timeout.ms', 'requestTimeoutMs']);
  return {
    clientId: configuredClientId ?? options.clientId ?? DEFAULT_CLIENT_ID,
    bootstrapBrokers,
    ...(connectionTimeoutMs === null ? {} : { connectTimeout: connectionTimeoutMs }),
    ...(requestTimeoutMs === null ? {} : { requestTimeout: requestTimeoutMs }),
    ...(tls === undefined ? {} : { tls: tls as TLSConnectionOptions }),
    ...(configuredSasl === undefined ? {} : { sasl: configuredSasl }),
    ...(options.clientOptions ?? {}),
  };
}

function readBootstrapBrokers(
  connection: ConnectionResult,
  extra: Readonly<Record<string, unknown>>,
): Broker[] {
  const configured = extra['bootstrap.servers'] ?? extra.bootstrap_servers ?? extra.bootstrapServers;
  const defaultPort = connection.port ?? DEFAULT_KAFKA_PORT;
  if (!Number.isInteger(defaultPort) || defaultPort < 1 || defaultPort > 65_535) {
    throw new RangeError('Kafka connection port must be an integer from 1 through 65535.');
  }

  if (configured !== undefined && configured !== null) {
    if (typeof configured === 'string') {
      return parseBrokerList(configured.split(','), defaultPort, 'Kafka bootstrap.servers');
    }
    if (Array.isArray(configured)) {
      if (configured.length === 0) throw new TypeError('Kafka bootstrap.servers must contain at least one broker.');
      return configured.map((value) => {
        if (typeof value === 'string') return parseBroker(value, defaultPort, 'Kafka bootstrap.servers');
        if (value === null || typeof value !== 'object' || Array.isArray(value)) {
          throw new TypeError('Kafka bootstrap.servers entries must be broker strings or objects.');
        }
        const host = (value as Record<string, unknown>).host;
        const port = (value as Record<string, unknown>).port ?? defaultPort;
        if (typeof host !== 'string') throw new TypeError('Kafka bootstrap broker host must be a string.');
        return validateBroker(host, port, 'Kafka bootstrap.servers');
      });
    }
    throw new TypeError('Kafka bootstrap.servers must be a string or an array of broker strings or objects.');
  }

  if (typeof connection.host !== 'string' || connection.host.trim().length === 0) {
    throw new TypeError('Kafka connection must set bootstrap.servers or a broker host.');
  }
  return parseBrokerList(connection.host.split(','), defaultPort, 'Kafka connection host');
}

function parseBrokerList(values: readonly string[], defaultPort: number, name: string): Broker[] {
  if (values.length === 0) throw new TypeError(`${name} must contain at least one broker.`);
  return values.map((value) => parseBroker(value, defaultPort, name));
}

function parseBroker(value: string, defaultPort: number, name: string): Broker {
  const broker = value.trim();
  if (broker.length === 0) throw new TypeError(`${name} must not contain an empty broker.`);
  if (broker.startsWith('[')) {
    const closingBracket = broker.indexOf(']');
    if (closingBracket < 2) throw new TypeError(`${name} contains an invalid IPv6 broker address.`);
    const host = broker.slice(1, closingBracket);
    const suffix = broker.slice(closingBracket + 1);
    if (suffix.length === 0) return { host, port: defaultPort };
    if (!suffix.startsWith(':')) throw new TypeError(`${name} contains an invalid broker port.`);
    return validateBroker(host, Number(suffix.slice(1)), name);
  }
  const colonCount = [...broker].filter((character) => character === ':').length;
  if (colonCount > 1) return { host: broker, port: defaultPort };
  if (colonCount === 1) {
    const separator = broker.lastIndexOf(':');
    return validateBroker(broker.slice(0, separator), Number(broker.slice(separator + 1)), name);
  }
  return { host: broker, port: defaultPort };
}

function validateBroker(host: string, port: unknown, name: string): Broker {
  const normalizedHost = host.trim();
  if (normalizedHost.length === 0 || /\s/u.test(normalizedHost)) {
    throw new TypeError(`${name} broker host must be a non-empty hostname or IP address.`);
  }
  if (typeof port !== 'number' || !Number.isInteger(port) || port < 1 || port > 65_535) {
    throw new RangeError(`${name} broker port must be an integer from 1 through 65535.`);
  }
  return { host: normalizedHost, port };
}

function readSaslOptions(
  extra: Readonly<Record<string, unknown>>,
  connection: ConnectionResult,
): SASLOptions | undefined {
  const configuredMechanism = readOptionalString(extra, ['sasl.mechanism', 'sasl_mechanism'])?.toUpperCase() ?? null;
  const connectionUsername = connection.login?.trim() ?? '';
  const connectionPassword = connection.password ?? '';
  const username = readOptionalString(extra, ['sasl.username', 'sasl_username']) ??
    (connectionUsername.length === 0 ? null : connectionUsername);
  const password = readOptionalSecret(extra, ['sasl.password', 'sasl_password']) ??
    (connectionPassword.length === 0 ? null : connectionPassword);
  const token = readOptionalSecret(extra, ['sasl.oauthbearer.token', 'sasl.token']);
  const hasSaslDetails = configuredMechanism !== null || username !== null || password !== null || token !== null;
  if (!hasSaslDetails) return undefined;

  const mechanism: string = configuredMechanism ?? (token !== null ? 'OAUTHBEARER' : 'PLAIN');
  if (mechanism === 'PLAIN' || mechanism === 'SCRAM-SHA-256' || mechanism === 'SCRAM-SHA-512') {
    if ((username?.trim().length ?? 0) === 0 || (password?.length ?? 0) === 0) {
      throw new TypeError('Kafka SASL authentication requires both a username and password.');
    }
    return { mechanism, username: username as string, password: password as string };
  }
  if (mechanism === 'OAUTHBEARER') {
    if (token === null || token.length === 0) {
      throw new TypeError('Kafka OAUTHBEARER requires sasl.oauthbearer.token or clientOptions.sasl.');
    }
    return { mechanism, token };
  }
  if (mechanism === 'GSSAPI') {
    throw new TypeError('Kafka GSSAPI authentication requires clientOptions.sasl.authenticate.');
  }
  throw new TypeError('Kafka SASL mechanism must be PLAIN, SCRAM-SHA-256, SCRAM-SHA-512, OAUTHBEARER, or GSSAPI.');
}

function readTlsOptions(
  extra: Readonly<Record<string, unknown>>,
): TLSConnectionOptions | false | undefined {
  const value = extra.tls ?? extra.ssl;
  if (value === undefined || value === null) return undefined;
  if (typeof value === 'boolean') return value ? {} : false;
  if (typeof value !== 'object' || Array.isArray(value)) {
    throw new TypeError('Kafka connection extra tls must be a boolean or an options object.');
  }
  return { ...(value as TLSConnectionOptions) };
}

function readOptionalString(
  extra: Readonly<Record<string, unknown>>,
  keys: readonly string[],
): string | null {
  for (const key of keys) {
    const value = extra[key];
    if (value === undefined || value === null) continue;
    if (typeof value !== 'string' || value.trim().length === 0) {
      throw new TypeError(`Kafka connection extra "${key}" must be a non-empty string.`);
    }
    return value.trim();
  }
  return null;
}

function readOptionalSecret(
  extra: Readonly<Record<string, unknown>>,
  keys: readonly string[],
): string | null {
  for (const key of keys) {
    const value = extra[key];
    if (value === undefined || value === null) continue;
    if (typeof value !== 'string' || value.trim().length === 0) {
      throw new TypeError(`Kafka connection extra "${key}" must be a non-empty string.`);
    }
    return value;
  }
  return null;
}

function readOptionalTimeout(
  extra: Readonly<Record<string, unknown>>,
  keys: readonly string[],
): number | null {
  for (const key of keys) {
    const value = extra[key];
    if (value === undefined || value === null) continue;
    const timeout = typeof value === 'number' ? value :
      typeof value === 'string' && /^\d+$/u.test(value.trim()) ? Number(value.trim()) : NaN;
    if (!Number.isSafeInteger(timeout) || timeout < 1) {
      throw new RangeError(`Kafka connection extra "${key}" must be a positive safe integer.`);
    }
    return timeout;
  }
  return null;
}

function validateString(value: string, name: string): void {
  if (typeof value !== 'string' || value.trim().length === 0) {
    throw new TypeError(`${name} must be a non-empty string.`);
  }
}

function validateTimeout(value: number | undefined, name: string): void {
  if (value !== undefined && (!Number.isSafeInteger(value) || value < 1)) {
    throw new RangeError(`${name} must be a positive safe integer.`);
  }
}

async function withScopedClient<T, Client>(
  client: Client,
  action: (client: Client) => Promise<T> | T,
  close: () => Promise<void>,
  name: string,
): Promise<T> {
  let actionFailed = false;
  try {
    return await action(client);
  } catch (error) {
    actionFailed = true;
    throw error;
  } finally {
    try {
      await close();
    } catch (error) {
      if (!actionFailed) throw new Error(`${name} close failed.`, { cause: error });
    }
  }
}
