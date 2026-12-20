import { Buffer } from 'node:buffer';
import { createPollingSensorTrigger, deferrableSensor, getClient, getDefaultDeferrable, sensor, Task } from 'airflow-typescript';
import type {
  ConnectionProvider, ConnectionResult, ConnectionTestProvider, JsonValue, SensorMode, SensorOptions, TaskContext,
  TriggerFactory, YamlDagOperator,
} from 'airflow-typescript';
import { HttpResponseError } from './error-definitions.js';


const DEFAULT_HTTP_CONN_ID = 'http_default';
type HttpHeadersInit = NonNullable<ConstructorParameters<typeof Headers>[0]>;

export interface HttpHookOptions {
  readonly httpConnId?: string;
  readonly method?: string;
  readonly fetch?: typeof globalThis.fetch;
  readonly connection?: ConnectionResult;
}

export interface HttpHookRequestOptions extends Omit<RequestInit, 'headers' | 'method'> {
  readonly method?: string;
  readonly headers?: HttpHeadersInit;
  readonly query?: URLSearchParams;
  readonly checkResponse?: boolean;
}

export { HttpResponseError } from './error-definitions.js';

export class HttpHook {
  readonly httpConnId: string;
  readonly method: string;
  readonly #fetch: typeof globalThis.fetch;
  readonly #connection: ConnectionResult | undefined;

  constructor(options: HttpHookOptions = {}) {
    const httpConnId = options.httpConnId ?? DEFAULT_HTTP_CONN_ID;
    if (typeof httpConnId !== 'string' || httpConnId.trim().length === 0 || httpConnId.length > 250) {
      throw new TypeError('HTTP connection ID must contain 1 through 250 characters.');
    }
    this.httpConnId = httpConnId;
    if (options.connection !== undefined && options.connection.id !== httpConnId) {
      throw new TypeError('Resolved HTTP connection ID does not match the hook.');
    }
    this.#connection = options.connection;
    this.method = normalizeMethod(options.method ?? 'POST');
    this.#fetch = options.fetch ?? globalThis.fetch;
    if (typeof this.#fetch !== 'function') {
      throw new TypeError('HTTP hook requires a Fetch implementation.');
    }
    Object.freeze(this);
  }

  async run(endpoint = '', options: HttpHookRequestOptions = {}): Promise<Response> {
    if (typeof endpoint !== 'string') {
      throw new TypeError('HTTP endpoint must be a string.');
    }
    if (options === null || typeof options !== 'object' || Array.isArray(options)) {
      throw new TypeError('HTTP request options must be an object.');
    }
    const {
      method,
      headers: requestHeaders,
      query,
      checkResponse = true,
      ...fetchOptions
    } = options;
    if (typeof checkResponse !== 'boolean') {
      throw new TypeError('HTTP checkResponse must be a boolean.');
    }
    const normalizedMethod = normalizeMethod(method ?? this.method);
    const connection = this.#connection ?? await getClient().getConnectionOrThrow(this.httpConnId);
    const url = new URL(urlFromEndpoint(createBaseUrl(connection), endpoint));
    query?.forEach((value, name) => url.searchParams.append(name, value));
    const response = await this.#fetch(url.toString(), {
      ...fetchOptions,
      method: normalizedMethod,
      headers: createHeaders(connection, requestHeaders),
    });
    if (checkResponse && response.status >= 400) {
      await releaseResponseBody(response);
      throw new HttpResponseError(response);
    }
    return response;
  }
}

export const httpConnectionTestProvider: ConnectionTestProvider = Object.freeze({
  connectionTypes: Object.freeze(['http']),
  async testConnection(connection: ConnectionResult, options?: { readonly signal?: AbortSignal }): Promise<string> {
    const response = await globalThis.fetch(createBaseUrl(connection), {
      method: 'POST',
      headers: createHeaders(connection),
      ...(options?.signal === undefined ? {} : { signal: options.signal }),
    });
    await releaseResponseBody(response);
    if (response.status >= 400) {
      throw new HttpResponseError(response);
    }
    return 'HTTP connection test succeeded.';
  },
});

export const httpConnectionProvider: ConnectionProvider = Object.freeze({
  name: 'http',
  airflowProvider: Object.freeze({
    packageName: 'airflow-typescript-provider-http',
    name: 'HTTP',
    description: 'HTTP hook for airflow-typescript.',
    version: '0.1.0',
    documentationUrl: null,
  }),
  defaultConnections: Object.freeze([
    Object.freeze({
      connectionId: DEFAULT_HTTP_CONN_ID,
      connType: 'http',
      host: 'https://www.httpbin.org/',
    }),
  ]),
  connectionTestProvider: httpConnectionTestProvider,
});

const HTTP_REQUEST_TRIGGER = 'airflow_typescript.http_request';
const httpRequestTrigger: TriggerFactory = (args, client) => {
  const arguments_ = args.arguments;
  const configuration = args.configuration;
  if (client === undefined || !isRecord(arguments_) || !isRecord(configuration)) {
    throw new TypeError('Invalid HTTP request trigger arguments.');
  }
  const settings = httpYamlSettings({
    method: configuration.method,
    extra_options: configuration.extraOptions,
    request_kwargs: configuration.requestKwargs,
    deferrable: false,
  }, false);
  return {
    async run(signal) {
      const response = await runHttpYaml({ client, signal }, arguments_, settings, false);
      return { type: HTTP_REQUEST_TRIGGER, status: 'success', body: await response.text() };
    },
  };
};

const httpOperator: YamlDagOperator = {
  templateFields: ['endpoint', 'data', 'headers', 'http_conn_id'],
  triggerFactories: Object.freeze({ [HTTP_REQUEST_TRIGGER]: httpRequestTrigger }),
  create(taskId, options, staticArguments) {
    const settings = httpYamlSettings(staticArguments, false);
    return new Task(taskId, async (context, arguments_) => {
      if (settings.deferrable) {
        if (context.triggerEvent !== undefined) {
          const event = context.triggerEvent;
          if (!isRecord(event) || event.type !== HTTP_REQUEST_TRIGGER ||
              event.status !== 'success' || typeof event.body !== 'string') {
            throw new Error('The HTTP operator received an unexpected trigger event.');
          }
          if (settings.logResponse) console.info(event.body);
          return event.body;
        }
        if (settings.warnOnNonIdempotent && !['GET', 'HEAD', 'OPTIONS', 'PUT', 'DELETE', 'TRACE'].includes(settings.method)) {
          console.warn('A restarted HTTP trigger may repeat this request. Use an idempotency key when appropriate.');
        }
        return context.defer({
          type: HTTP_REQUEST_TRIGGER,
          args: {
            arguments: arguments_ as Readonly<Record<string, JsonValue>>,
            configuration: httpTriggerConfiguration(settings),
          },
        });
      }
      const response = await runHttpYaml(context, arguments_, settings, false);
      const body = await response.text();
      if (settings.logResponse) console.info(body);
      return body;
    }, { ...options, operatorName: 'HttpOperator' });
  },
};

const HTTP_SENSOR_TRIGGER = 'airflow_typescript.http_sensor';
const httpSensorTrigger = createPollingSensorTrigger(HTTP_SENSOR_TRIGGER, async (client, args, configuration, signal) => {
  if (!isRecord(configuration)) throw new TypeError('Invalid HTTP sensor trigger configuration.');
  const settings = httpYamlSettings({
    method: configuration.method,
    extra_options: configuration.extraOptions,
    request_kwargs: configuration.requestKwargs,
    response_error_codes_allowlist: configuration.allowedStatuses,
  }, true);
  return await pokeHttpSensor({ client, signal }, args, settings);
});

const httpSensor: YamlDagOperator = {
  templateFields: ['endpoint', 'request_params', 'headers', 'http_conn_id'],
  requiredFields: ['endpoint'],
  triggerFactories: Object.freeze({ [HTTP_SENSOR_TRIGGER]: httpSensorTrigger }),
  create(taskId, options, staticArguments) {
    const settings = httpYamlSettings(staticArguments, true);
    const sensorOptions: SensorOptions = { ...options, ...settings.sensorOptions, operatorName: 'HttpSensor' };
    const poke = (context: HttpExecutionContext, arguments_: Readonly<Record<string, unknown>>) =>
      pokeHttpSensor(context, arguments_, settings);
    if (settings.deferrable && !sensorOptions.silentFail && !sensorOptions.neverFail &&
        !sensorOptions.exponentialBackoff) {
      return deferrableSensor(taskId, poke, sensorOptions, HTTP_SENSOR_TRIGGER, {
        method: settings.method,
        extraOptions: settings.extraOptions as import('airflow-typescript').JsonValue,
        requestKwargs: settings.requestKwargs as import('airflow-typescript').JsonValue,
        allowedStatuses: settings.allowedStatuses,
      });
    }
    return sensor(taskId, poke, sensorOptions);
  },
};

export const httpYamlDagOperators: Readonly<Record<string, YamlDagOperator>> = Object.freeze({
  'airflow.providers.http.operators.http.HttpOperator': httpOperator,
  HttpOperator: httpOperator,
  'airflow.providers.http.sensors.http.HttpSensor': httpSensor,
  HttpSensor: httpSensor,
});

interface HttpYamlSettings {
  readonly method: string;
  readonly extraOptions: Readonly<Record<string, unknown>>;
  readonly requestKwargs: Readonly<Record<string, unknown>>;
  readonly logResponse: boolean;
  readonly deferrable: boolean;
  readonly warnOnNonIdempotent: boolean;
  readonly allowedStatuses: readonly string[];
  readonly sensorOptions: SensorOptions;
}

function httpYamlSettings(values: Readonly<Record<string, unknown>>, isSensor: boolean): HttpYamlSettings {
  const allowed = new Set(['method', 'extra_options', 'request_kwargs', 'deferrable', ...(isSensor ? [
    'response_error_codes_allowlist', 'poke_interval', 'timeout', 'mode', 'soft_fail', 'silent_fail', 'never_fail',
    'exponential_backoff', 'max_wait',
  ] : ['log_response', 'warn_on_non_idempotent'])]);
  for (const key of Object.keys(values)) {
    if (!allowed.has(key)) throw new TypeError(`Unsupported HTTP operator argument "${key}".`);
  }
  if (values.deferrable !== undefined && typeof values.deferrable !== 'boolean') {
    throw new TypeError('deferrable must be a boolean.');
  }
  if (values.warn_on_non_idempotent !== undefined && typeof values.warn_on_non_idempotent !== 'boolean') {
    throw new TypeError('warn_on_non_idempotent must be a boolean.');
  }
  const method = values.method ?? (isSensor ? 'GET' : 'POST');
  if (typeof method !== 'string' || !/^[!#$%&'*+.^_`|~0-9A-Za-z-]+$/u.test(method)) {
    throw new TypeError('HTTP method must be a valid token.');
  }
  const extraOptions = yamlObject(values.extra_options, 'extra_options');
  const requestKwargs = yamlObject(values.request_kwargs, 'request_kwargs');
  requireYamlKeys(extraOptions, ['timeout', 'allow_redirects', 'check_response'], 'extra_options');
  requireYamlKeys(requestKwargs, ['params', 'json'], 'request_kwargs');
  if (['GET', 'HEAD'].includes(method.toUpperCase()) && requestKwargs.json != null) {
    throw new TypeError('HTTP GET and HEAD requests cannot carry a JSON body.');
  }
  for (const key of ['allow_redirects', 'check_response']) {
    if (extraOptions[key] !== undefined && typeof extraOptions[key] !== 'boolean') {
      throw new TypeError(`extra_options.${key} must be a boolean.`);
    }
  }
  if (extraOptions.timeout !== undefined && extraOptions.timeout !== null) yamlSeconds(extraOptions.timeout, 'extra_options.timeout', true);
  if (values.log_response !== undefined && typeof values.log_response !== 'boolean') {
    throw new TypeError('log_response must be a boolean.');
  }
  const statuses = values.response_error_codes_allowlist ?? ['404'];
  if (!Array.isArray(statuses) || statuses.some((status) => typeof status !== 'string' || !/^[45]\d{2}$/u.test(status))) {
    throw new TypeError('response_error_codes_allowlist must contain HTTP error status codes as strings.');
  }
  const sensorOptions: Record<string, unknown> = {};
  if (isSensor) {
    if (values.poke_interval !== undefined) sensorOptions.pokeIntervalMs = yamlSeconds(values.poke_interval, 'poke_interval', true);
    if (values.timeout !== undefined) sensorOptions.timeoutMs = yamlSeconds(values.timeout, 'timeout', false);
    if (values.max_wait != null) sensorOptions.maxWaitMs = yamlSeconds(values.max_wait, 'max_wait', true);
    if (values.mode !== undefined) {
      if (values.mode !== 'poke' && values.mode !== 'reschedule') throw new TypeError('Sensor mode must be poke or reschedule.');
      sensorOptions.mode = values.mode as SensorMode;
    }
    for (const [key, target] of [
      ['soft_fail', 'softFail'], ['silent_fail', 'silentFail'], ['never_fail', 'neverFail'],
      ['exponential_backoff', 'exponentialBackoff'],
    ] as const) {
      if (values[key] !== undefined) {
        if (typeof values[key] !== 'boolean') throw new TypeError(`${key} must be a boolean.`);
        sensorOptions[target] = values[key];
      }
    }
  }
  return {
    method: method.toUpperCase(), extraOptions, requestKwargs, logResponse: values.log_response === true,
    deferrable: (values.deferrable as boolean | undefined) ?? getDefaultDeferrable(),
    warnOnNonIdempotent: values.warn_on_non_idempotent !== false,
    allowedStatuses: statuses as string[], sensorOptions: sensorOptions as SensorOptions,
  };
}

function httpTriggerConfiguration(settings: HttpYamlSettings): Readonly<Record<string, JsonValue>> {
  return {
    method: settings.method,
    extraOptions: settings.extraOptions as JsonValue,
    requestKwargs: settings.requestKwargs as JsonValue,
    allowedStatuses: settings.allowedStatuses,
  };
}

interface HttpExecutionContext {
  readonly signal?: AbortSignal;
  readonly client: Pick<TaskContext['client'], 'getConnectionOrThrow'>;
}

async function pokeHttpSensor(
  context: HttpExecutionContext, arguments_: Readonly<Record<string, unknown>>, settings: HttpYamlSettings,
): Promise<boolean> {
  try {
    const response = await runHttpYaml(context, arguments_, settings, true);
    await releaseResponseBody(response);
    return true;
  } catch (error) {
    if (error instanceof HttpResponseError && settings.allowedStatuses.includes(String(error.status))) return false;
    throw error;
  }
}

async function runHttpYaml(
  context: HttpExecutionContext, arguments_: Readonly<Record<string, unknown>>, settings: HttpYamlSettings, isSensor: boolean,
): Promise<Response> {
  const connId = arguments_.http_conn_id ?? DEFAULT_HTTP_CONN_ID;
  const endpoint = arguments_.endpoint ?? '';
  if (typeof connId !== 'string' || typeof endpoint !== 'string') {
    throw new TypeError('HTTP connection ID and endpoint must be strings.');
  }
  const headers = yamlObject(arguments_.headers, 'headers');
  if (Object.values(headers).some((value) => typeof value !== 'string')) {
    throw new TypeError('HTTP headers must contain string values.');
  }
  const data = isSensor ? arguments_.request_params : arguments_.data;
  const query = settings.method === 'GET' ? yamlQuery(data) : new URLSearchParams();
  yamlQuery(settings.requestKwargs.params).forEach((value, name) => query.append(name, value));
  const requestHeaders = new Headers(headers as Record<string, string>);
  let body: NonNullable<RequestInit['body']> | undefined;
  if (settings.method !== 'GET' && settings.method !== 'HEAD') {
    if (typeof data === 'string' && data.length > 0) body = data;
    else if (data != null && typeof data !== 'string') {
      const form = yamlQuery(data);
      if (form.size > 0) body = form;
    }
    if (body === undefined && settings.requestKwargs.json != null) {
      body = JSON.stringify(settings.requestKwargs.json);
      if (!requestHeaders.has('content-type')) requestHeaders.set('content-type', 'application/json');
    }
  }
  const timeout = settings.extraOptions.timeout;
  const signals = [context.signal, timeout == null ? undefined : AbortSignal.timeout(yamlSeconds(timeout, 'timeout', true))]
    .filter((signal): signal is AbortSignal => signal !== undefined);
  const signal = signals.length === 0 ? undefined : signals.length === 1 ? signals[0] : AbortSignal.any(signals);
  const redirects = settings.extraOptions.allow_redirects;
  const connection = await context.client.getConnectionOrThrow(connId);
  return await new HttpHook({ httpConnId: connId, method: settings.method, connection }).run(endpoint, {
    headers: requestHeaders,
    query,
    checkResponse: settings.extraOptions.check_response !== false,
    ...(body === undefined ? {} : { body }),
    ...(signal === undefined ? {} : { signal }),
    ...(redirects === undefined ? {} : { redirect: redirects ? 'follow' : 'manual' }),
  });
}

function yamlObject(value: unknown, name: string): Readonly<Record<string, unknown>> {
  if (value == null) return {};
  if (!isRecord(value)) throw new TypeError(`${name} must be an object.`);
  return value;
}

function requireYamlKeys(value: Readonly<Record<string, unknown>>, allowed: readonly string[], name: string): void {
  const unknown = Object.keys(value).filter((key) => !allowed.includes(key));
  if (unknown.length > 0) throw new TypeError(`${name} contains unsupported arguments ${unknown.join(', ')}.`);
}

function yamlSeconds(value: unknown, name: string, positive: boolean): number {
  if (typeof value !== 'number' || !Number.isFinite(value) || value < 0 || (positive && value === 0)) {
    throw new TypeError(`${name} must be ${positive ? 'a positive' : 'a non-negative'} number of seconds.`);
  }
  const milliseconds = Math.ceil(value * 1_000);
  if (!Number.isSafeInteger(milliseconds) || milliseconds > 2_147_483_647) {
    throw new RangeError(`${name} exceeds the supported duration.`);
  }
  return milliseconds;
}

function yamlQuery(value: unknown): URLSearchParams {
  if (typeof value === 'string') return new URLSearchParams(value);
  const query = new URLSearchParams();
  for (const [key, raw] of Object.entries(yamlObject(value, 'HTTP data'))) {
    for (const item of Array.isArray(raw) ? raw : [raw]) {
      if (item == null) continue;
      if (!['string', 'number', 'boolean'].includes(typeof item)) {
        throw new TypeError('HTTP parameters must contain scalar values or lists of scalar values.');
      }
      query.append(key, String(item));
    }
  }
  return query;
}

function createBaseUrl(connection: ConnectionResult): string {
  if (connection.type.toLowerCase() !== 'http') {
    throw new TypeError(
      `Connection "${connection.id}" has type "${connection.type}"; an HTTP connection is required.`,
    );
  }
  const host = connection.host?.trim() ?? '';
  if (host.length === 0) {
    throw new TypeError(`HTTP connection "${connection.id}" requires a host.`);
  }

  const schema = (connection.schema?.trim() || 'http').toLowerCase();
  if (!['http', 'https'].includes(schema)) {
    throw new TypeError(`HTTP connection "${connection.id}" schema must be "http" or "https".`);
  }
  const urlInput = host.includes('://') ? host : `${schema}://${formatHost(host)}`;
  let url: URL;
  try {
    url = new URL(urlInput);
  } catch {
    throw new TypeError(`HTTP connection "${connection.id}" has an invalid host URL.`);
  }
  if (url.protocol !== 'http:' && url.protocol !== 'https:') {
    throw new TypeError(`HTTP connection "${connection.id}" URL must use HTTP or HTTPS.`);
  }
  if (url.username.length > 0 || url.password.length > 0) {
    throw new TypeError(`HTTP connection "${connection.id}" must store credentials in its login and password fields.`);
  }
  if (connection.port !== null) {
    if (!Number.isSafeInteger(connection.port) || connection.port < 1 || connection.port > 65_535) {
      throw new RangeError('HTTP connection port must be between 1 and 65535.');
    }
    url.port = String(connection.port);
  }
  return url.toString().replace(/\/$/u, '');
}

function formatHost(host: string): string {
  if (host.startsWith('[') || host.includes('/') || host.includes('?') || host.includes('#')) {
    return host;
  }
  if ((host.match(/:/gu)?.length ?? 0) > 1) {
    return `[${host}]`;
  }
  return host;
}

function urlFromEndpoint(baseUrl: string, endpoint: string): string {
  const combinedUrl = baseUrl && !baseUrl.endsWith('/') && endpoint && !endpoint.startsWith('/')
    ? `${baseUrl}/${endpoint}`
    : `${baseUrl}${endpoint}`;
  try {
    return new URL(combinedUrl).toString();
  } catch {
    throw new TypeError('HTTP connection and endpoint must form a valid URL.');
  }
}

function createHeaders(connection: ConnectionResult, requestHeaders?: HttpHeadersInit): Headers {
  const headers = new Headers();
  if (connection.login !== null && connection.login.length > 0) {
    headers.set(
      'authorization',
      `Basic ${Buffer.from(`${connection.login}:${connection.password ?? ''}`, 'utf8').toString('base64')}`,
    );
  }

  const extraHeaders = connection.extra?.headers;
  if (extraHeaders !== undefined && extraHeaders !== null) {
    if (!isRecord(extraHeaders)) {
      throw new TypeError('HTTP connection extra "headers" must be an object of string values.');
    }
    for (const [name, value] of Object.entries(extraHeaders)) {
      if (typeof value !== 'string') {
        throw new TypeError(`HTTP connection extra header "${name}" must be a string.`);
      }
      headers.set(name, value);
    }
  }
  if (requestHeaders !== undefined) {
    new Headers(requestHeaders).forEach((value, name) => headers.set(name, value));
  }
  return headers;
}

function normalizeMethod(method: string): string {
  if (typeof method !== 'string' || method.trim().length === 0 || /\s/u.test(method)) {
    throw new TypeError('HTTP method must be a non-empty token without whitespace.');
  }
  return method.toUpperCase();
}

async function releaseResponseBody(response: Response): Promise<void> {
  await response.body?.cancel().catch(() => undefined);
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}
