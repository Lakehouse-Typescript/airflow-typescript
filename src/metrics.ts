import { createSocket } from 'node:dgram';
import { getAirflowConfigBoolean } from './config.js';
import type { Socket } from 'node:dgram';
import { Metadata } from '@grpc/grpc-js';
import type {
  Gauge as OTelGauge,
  Histogram as OTelHistogram,
  MeterProvider as OTelMeterProvider,
  UpDownCounter as OTelUpDownCounter,
} from '@opentelemetry/api';
import { OTLPMetricExporter as OtlpHttpJsonMetricExporter } from '@opentelemetry/exporter-metrics-otlp-http';
import { OTLPMetricExporter as OtlpGrpcMetricExporter } from '@opentelemetry/exporter-metrics-otlp-grpc';
import { OTLPMetricExporter as OtlpHttpProtoMetricExporter } from '@opentelemetry/exporter-metrics-otlp-proto';
import { defaultResource, resourceFromAttributes } from '@opentelemetry/resources';
import {
  AggregationType,
  InstrumentType,
  MeterProvider,
  PeriodicExportingMetricReader,
} from '@opentelemetry/sdk-metrics';

export type MetricAttributeValue = string | number | boolean;
export type MetricAttributes = Readonly<Record<string, MetricAttributeValue>>;

export interface MetricRecorder {
  increment(name: string, value?: number, attributes?: MetricAttributes): void;
  decrement(name: string, value?: number, attributes?: MetricAttributes): void;
  gauge(name: string, value: number, attributes?: MetricAttributes): void;
  timing(name: string, milliseconds: number, attributes?: MetricAttributes): void;
  close(): void | Promise<void>;
}

const emptyMetricAttributes: MetricAttributes = Object.freeze({});

export function teamMetricAttributes(team: string | null | undefined): MetricAttributes {
  return team == null || getAirflowConfigBoolean('core', 'multi_team') !== true
    ? emptyMetricAttributes : Object.freeze({ team_name: team });
}

export async function dagTeamMetricAttributes(
  store: { getDagTeamName(dagId: string): Promise<string | null> }, dagId: string,
): Promise<MetricAttributes> {
  if (getAirflowConfigBoolean('core', 'multi_team') !== true) return emptyMetricAttributes;
  try {
    return teamMetricAttributes(await store.getDagTeamName(dagId));
  } catch {
    return emptyMetricAttributes;
  }
}

export function withMetricAttributes(recorder: MetricRecorder, attributes: MetricAttributes): MetricRecorder {
  if (Object.keys(attributes).length === 0) return recorder;
  const merge = (extra?: MetricAttributes): MetricAttributes => ({ ...extra, ...attributes });
  return {
    increment: (name, value, extra) => recorder.increment(name, value, merge(extra)),
    decrement: (name, value, extra) => recorder.decrement(name, value, merge(extra)),
    gauge: (name, value, extra) => recorder.gauge(name, value, merge(extra)),
    timing: (name, value, extra) => recorder.timing(name, value, merge(extra)),
    close: () => recorder.close(),
  };
}

export type StatsDTagFormat = 'none' | 'datadog' | 'influxdb';

export interface StatsDMetricRecorderOptions {
  readonly host?: string;
  readonly port?: number;
  readonly prefix?: string;
  readonly tagFormat?: StatsDTagFormat;
  readonly onError?: (error: Error) => void;
}

export interface OpenTelemetryMetricRecorderOptions {
  readonly meterProvider?: OTelMeterProvider;
  readonly prefix?: string;
  readonly serviceName?: string;
  readonly resourceAttributes?: MetricAttributes;
  readonly exportIntervalMs?: number;
  readonly exportTimeoutMs?: number;
  readonly environment?: NodeJS.ProcessEnv;
  readonly onError?: (error: Error) => void;
}

export class NoopMetricRecorder implements MetricRecorder {
  increment(_name: string, _value = 1, _attributes?: MetricAttributes): void {}

  decrement(_name: string, _value = 1, _attributes?: MetricAttributes): void {}

  gauge(_name: string, _value: number, _attributes?: MetricAttributes): void {}

  timing(_name: string, _milliseconds: number, _attributes?: MetricAttributes): void {}

  close(): void {}
}

export class CompositeMetricRecorder implements MetricRecorder {
  readonly #recorders: readonly MetricRecorder[];

  constructor(recorders: readonly MetricRecorder[]) {
    if (recorders.length === 0) {
      throw new TypeError('A composite metric recorder requires at least one recorder.');
    }
    this.#recorders = Object.freeze([...recorders]);
  }

  increment(name: string, value = 1, attributes?: MetricAttributes): void {
    for (const recorder of this.#recorders) {
      recorder.increment(name, value, attributes);
    }
  }

  decrement(name: string, value = 1, attributes?: MetricAttributes): void {
    for (const recorder of this.#recorders) {
      recorder.decrement(name, value, attributes);
    }
  }

  gauge(name: string, value: number, attributes?: MetricAttributes): void {
    for (const recorder of this.#recorders) {
      recorder.gauge(name, value, attributes);
    }
  }

  timing(name: string, milliseconds: number, attributes?: MetricAttributes): void {
    for (const recorder of this.#recorders) {
      recorder.timing(name, milliseconds, attributes);
    }
  }

  async close(): Promise<void> {
    await Promise.all(this.#recorders.map(async (recorder) => await recorder.close()));
  }
}

export class StatsDMetricRecorder implements MetricRecorder {
  readonly host: string;
  readonly port: number;
  readonly prefix: string;
  readonly tagFormat: StatsDTagFormat;
  readonly #socket: Socket;
  readonly #onError: (error: Error) => void;
  #closed = false;
  #hasSentMetric = false;

  constructor(options: StatsDMetricRecorderOptions = {}) {
    this.host = options.host ?? '127.0.0.1';
    this.port = options.port ?? 8125;
    this.prefix = options.prefix ?? 'airflow';
    this.tagFormat = options.tagFormat ?? 'none';
    this.#onError = options.onError ?? ((error) => {
      console.error('StatsD metric export failed: ' + error.message);
    });
    if (this.host.trim().length === 0) {
      throw new TypeError('StatsD host must not be empty.');
    }
    if (!Number.isSafeInteger(this.port) || this.port < 1 || this.port > 65_535) {
      throw new RangeError('StatsD port must be an integer from 1 through 65535.');
    }
    if (this.prefix.length > 0) {
      validateMetricName(this.prefix);
    }
    if (this.tagFormat !== 'none' && this.tagFormat !== 'datadog' && this.tagFormat !== 'influxdb') {
      throw new TypeError('StatsD tag format must be "none", "datadog", or "influxdb".');
    }
    this.#socket = createSocket('udp4');
    this.#socket.on('error', (error) => this.#reportError(error));
  }

  increment(name: string, value = 1, attributes?: MetricAttributes): void {
    validateCounterValue(value);
    this.#send(name, value, 'c', attributes);
  }

  decrement(name: string, value = 1, attributes?: MetricAttributes): void {
    validateCounterValue(value);
    this.#send(name, -value, 'c', attributes);
  }

  gauge(name: string, value: number, attributes?: MetricAttributes): void {
    validateFiniteValue(value, 'Gauge value');
    this.#send(name, value, 'g', attributes);
  }

  timing(name: string, milliseconds: number, attributes?: MetricAttributes): void {
    validateFiniteValue(milliseconds, 'Metric timing');
    if (milliseconds < 0) {
      throw new RangeError('Metric timing must not be negative.');
    }
    this.#send(name, milliseconds, 'ms', attributes);
  }

  close(): void {
    if (this.#closed) {
      return;
    }
    this.#closed = true;
    if (this.#hasSentMetric) {
      try {
        this.#socket.close();
      } catch (error) {
        this.#reportError(toError(error));
      }
    }
  }

  #send(
    name: string,
    value: number,
    type: 'c' | 'g' | 'ms',
    attributes?: MetricAttributes,
  ): void {
    if (this.#closed) {
      return;
    }
    validateMetricName(name);
    const metricName = this.prefix.length === 0 ? name : this.prefix + '.' + name;
    validateMetricName(metricName);
    const normalizedAttributes = normalizeMetricAttributes(attributes);
    const taggedName = this.tagFormat === 'influxdb'
      ? appendInfluxDbTags(metricName, normalizedAttributes)
      : metricName;
    const tags = this.tagFormat === 'datadog' ? formatDogStatsDTags(normalizedAttributes) : '';
    const message = Buffer.from(taggedName + ':' + String(value) + '|' + type + tags);
    this.#hasSentMetric = true;
    try {
      this.#socket.send(message, this.port, this.host, (error) => {
        if (error !== null) {
          this.#reportError(error);
        }
      });
    } catch (error) {
      this.#reportError(toError(error));
    }
  }

  #reportError(error: Error): void {
    try {
      this.#onError(error);
    } catch {
      // Metric delivery errors are isolated from workflow execution.
    }
  }
}

export class OpenTelemetryMetricRecorder implements MetricRecorder {
  readonly prefix: string;
  readonly #meterProvider: OTelMeterProvider;
  readonly #ownedMeterProvider: MeterProvider | null;
  readonly #meter: ReturnType<OTelMeterProvider['getMeter']>;
  readonly #onError: (error: Error) => void;
  readonly #counters = new Map<string, OTelUpDownCounter>();
  readonly #gauges = new Map<string, OTelGauge>();
  readonly #histograms = new Map<string, OTelHistogram>();
  #closed = false;

  constructor(options: OpenTelemetryMetricRecorderOptions = {}) {
    this.prefix = options.prefix ?? 'airflow';
    this.#onError = options.onError ?? ((error) => {
      console.error('OpenTelemetry metric shutdown failed: ' + error.message);
    });
    if (this.prefix.length > 0) {
      validateMetricName(this.prefix);
    }
    if (options.meterProvider !== undefined) {
      this.#meterProvider = options.meterProvider;
      this.#ownedMeterProvider = null;
    } else {
      const environment = options.environment ?? process.env;
      const exportIntervalMs = options.exportIntervalMs ?? readPositiveInteger(
        environment.OTEL_METRIC_EXPORT_INTERVAL,
        60_000,
        'OTEL_METRIC_EXPORT_INTERVAL',
      );
      const exportTimeoutMs = options.exportTimeoutMs ?? readPositiveInteger(
        environment.OTEL_METRIC_EXPORT_TIMEOUT,
        30_000,
        'OTEL_METRIC_EXPORT_TIMEOUT',
      );
      const resourceAttributes = {
        ...parseOtelResourceAttributes(environment.OTEL_RESOURCE_ATTRIBUTES),
        ...normalizeMetricAttributes(options.resourceAttributes),
      };
      const configuredServiceName = environment.OTEL_SERVICE_NAME?.trim();
      const serviceName = options.serviceName ?? (configuredServiceName === '' ? undefined : configuredServiceName) ??
        resourceAttributes['service.name'] ?? 'airflow';
      if (typeof serviceName !== 'string' || serviceName.trim().length === 0) {
        throw new TypeError('OpenTelemetry service name must not be empty.');
      }
      resourceAttributes['service.name'] = serviceName;
      const resource = defaultResource().merge(resourceFromAttributes(resourceAttributes));
      const exporter = createOtlpMetricExporter(environment);
      const reader = new PeriodicExportingMetricReader({
        exporter,
        exportIntervalMillis: exportIntervalMs,
        exportTimeoutMillis: exportTimeoutMs,
      });
      this.#ownedMeterProvider = new MeterProvider({ resource, readers: [reader] });
      this.#meterProvider = this.#ownedMeterProvider;
    }
    this.#meter = this.#meterProvider.getMeter('airflow-typescript');
  }

  increment(name: string, value = 1, attributes?: MetricAttributes): void {
    if (this.#closed) {
      return;
    }
    validateCounterValue(value);
    this.#counter(name).add(value, normalizeMetricAttributes(attributes));
  }

  decrement(name: string, value = 1, attributes?: MetricAttributes): void {
    if (this.#closed) {
      return;
    }
    validateCounterValue(value);
    this.#counter(name).add(-value, normalizeMetricAttributes(attributes));
  }

  gauge(name: string, value: number, attributes?: MetricAttributes): void {
    if (this.#closed) {
      return;
    }
    validateFiniteValue(value, 'Gauge value');
    this.#gauge(name).record(value, normalizeMetricAttributes(attributes));
  }

  timing(name: string, milliseconds: number, attributes?: MetricAttributes): void {
    if (this.#closed) {
      return;
    }
    validateFiniteValue(milliseconds, 'Metric timing');
    if (milliseconds < 0) {
      throw new RangeError('Metric timing must not be negative.');
    }
    this.#histogram(name).record(milliseconds, normalizeMetricAttributes(attributes));
  }

  async close(): Promise<void> {
    if (this.#closed) {
      return;
    }
    this.#closed = true;
    if (this.#ownedMeterProvider === null) {
      return;
    }
    try {
      await this.#ownedMeterProvider.shutdown();
    } catch (error) {
      try {
        this.#onError(toError(error));
      } catch {
        // Metric shutdown errors are isolated from workflow execution.
      }
    }
  }

  #counter(name: string): OTelUpDownCounter {
    const instrumentName = this.#instrumentName(name);
    let instrument = this.#counters.get(instrumentName);
    if (instrument === undefined) {
      instrument = this.#meter.createUpDownCounter(instrumentName);
      this.#counters.set(instrumentName, instrument);
    }
    return instrument;
  }

  #gauge(name: string): OTelGauge {
    const instrumentName = this.#instrumentName(name);
    let instrument = this.#gauges.get(instrumentName);
    if (instrument === undefined) {
      instrument = this.#meter.createGauge(instrumentName);
      this.#gauges.set(instrumentName, instrument);
    }
    return instrument;
  }

  #histogram(name: string): OTelHistogram {
    const instrumentName = this.#instrumentName(name);
    let instrument = this.#histograms.get(instrumentName);
    if (instrument === undefined) {
      instrument = this.#meter.createHistogram(instrumentName, { unit: 'ms' });
      this.#histograms.set(instrumentName, instrument);
    }
    return instrument;
  }

  #instrumentName(name: string): string {
    validateMetricName(name);
    const instrumentName = this.prefix.length === 0 ? name : this.prefix + '.' + name;
    validateOtelMetricName(instrumentName);
    return instrumentName;
  }
}

export const noopMetricRecorder: MetricRecorder = Object.freeze(new NoopMetricRecorder());

export function createMetricRecorderFromEnvironment(
  environment: NodeJS.ProcessEnv = process.env,
): MetricRecorder {
  const recorders: MetricRecorder[] = [];
  if (isEnabled(environment.AIRFLOW_TS_STATSD_ON)) {
    const portValue = environment.AIRFLOW_TS_STATSD_PORT;
    const port = portValue === undefined ? 8125 : Number(portValue);
    const tagFormat = environment.AIRFLOW_TS_STATSD_TAG_FORMAT ?? 'none';
    recorders.push(new StatsDMetricRecorder({
      host: environment.AIRFLOW_TS_STATSD_HOST ?? '127.0.0.1',
      port,
      prefix: environment.AIRFLOW_TS_STATSD_PREFIX ?? 'airflow',
      tagFormat: tagFormat as StatsDTagFormat,
    }));
  }
  const otelExporter = environment.OTEL_METRICS_EXPORTER?.trim().toLowerCase();
  const otelEnabled = environment.AIRFLOW_TS_OTEL_ON === undefined
    ? otelExporter === 'otlp'
    : isEnabled(environment.AIRFLOW_TS_OTEL_ON);
  const sdkDisabled = environment.OTEL_SDK_DISABLED?.trim().toLowerCase() === 'true';
  if (otelEnabled && !sdkDisabled && otelExporter !== 'none') {
    if (otelExporter !== undefined && otelExporter !== 'otlp') {
      throw new TypeError('This metrics recorder supports OTEL_METRICS_EXPORTER values "otlp" and "none".');
    }
    recorders.push(new OpenTelemetryMetricRecorder({
      prefix: environment.AIRFLOW_TS_OTEL_PREFIX ?? 'airflow',
      environment,
    }));
  }
  if (recorders.length === 0) {
    return noopMetricRecorder;
  }
  if (recorders.length === 1) {
    return recorders[0]!;
  }
  return new CompositeMetricRecorder(recorders);
}

function createOtlpMetricExporter(environment: NodeJS.ProcessEnv) {
  const protocol = environment.OTEL_EXPORTER_OTLP_METRICS_PROTOCOL ??
    environment.OTEL_EXPORTER_OTLP_PROTOCOL ?? 'http/protobuf';
  const normalizedProtocol = protocol.trim().toLowerCase();
  const endpoint = resolveOtlpMetricsEndpoint(normalizedProtocol, environment);
  const headers = parseOtlpHeaders(
    environment.OTEL_EXPORTER_OTLP_METRICS_HEADERS ?? environment.OTEL_EXPORTER_OTLP_HEADERS,
  );
  const timeoutMillis = readPositiveInteger(
    environment.OTEL_EXPORTER_OTLP_METRICS_TIMEOUT ?? environment.OTEL_EXPORTER_OTLP_TIMEOUT,
    10_000,
    'OTEL_EXPORTER_OTLP_METRICS_TIMEOUT',
  );
  const aggregationPreference = (instrumentType: InstrumentType) => instrumentType === InstrumentType.HISTOGRAM
    ? { type: AggregationType.EXPONENTIAL_HISTOGRAM } as const
    : { type: AggregationType.DEFAULT } as const;
  const httpOptions = {
    url: endpoint,
    headers,
    timeoutMillis,
    aggregationPreference,
  };
  switch (normalizedProtocol) {
    case 'http/protobuf':
      return new OtlpHttpProtoMetricExporter(httpOptions);
    case 'http/json':
      return new OtlpHttpJsonMetricExporter(httpOptions);
    case 'grpc':
      const metadata = new Metadata();
      for (const [key, value] of Object.entries(headers)) {
        metadata.set(key.toLowerCase(), value);
      }
      return new OtlpGrpcMetricExporter({
        url: endpoint,
        metadata,
        timeoutMillis,
        aggregationPreference,
      });
    default:
      throw new TypeError('OTEL_EXPORTER_OTLP_METRICS_PROTOCOL must be "grpc", "http/protobuf", or "http/json".');
  }
}

function resolveOtlpMetricsEndpoint(
  protocol: string,
  environment: NodeJS.ProcessEnv,
): string {
  const metricsEndpoint = environment.OTEL_EXPORTER_OTLP_METRICS_ENDPOINT?.trim();
  if (metricsEndpoint !== undefined && metricsEndpoint.length > 0) {
    return metricsEndpoint;
  }
  const endpoint = environment.OTEL_EXPORTER_OTLP_ENDPOINT?.trim();
  if (endpoint === undefined || endpoint.length === 0) {
    return protocol === 'grpc' ? 'http://localhost:4317' : 'http://localhost:4318/v1/metrics';
  }
  if (protocol === 'grpc') {
    return endpoint;
  }
  return endpoint.replace(/\/+$/, '') + '/v1/metrics';
}

function parseOtlpHeaders(value: string | undefined): Record<string, string> {
  if (value === undefined || value.trim().length === 0) {
    return {};
  }
  const headers: Record<string, string> = {};
  try {
    for (const entry of value.split(',')) {
      const separator = entry.indexOf('=');
      if (separator <= 0) {
        throw new TypeError('Malformed OTLP header.');
      }
      const key = decodeURIComponent(entry.slice(0, separator).trim());
      const headerValue = decodeURIComponent(entry.slice(separator + 1));
      if (key.trim().length === 0) {
        throw new TypeError('Malformed OTLP header.');
      }
      headers[key] = headerValue;
    }
  } catch {
    throw new TypeError('OTLP exporter headers must be comma-separated, percent-encoded key=value pairs.');
  }
  return headers;
}

function parseOtelResourceAttributes(value: string | undefined): Record<string, string> {
  if (value === undefined || value.length === 0) {
    return {};
  }
  try {
    const attributes: Record<string, string> = {};
    for (const entry of value.split(',')) {
      const separator = entry.indexOf('=');
      if (separator <= 0) {
        throw new TypeError('Malformed resource attribute.');
      }
      const key = decodeURIComponent(entry.slice(0, separator));
      const attributeValue = decodeURIComponent(entry.slice(separator + 1));
      if (key.trim().length === 0) {
        throw new TypeError('Malformed resource attribute.');
      }
      attributes[key] = attributeValue;
    }
    return attributes;
  } catch {
    throw new TypeError('OTEL_RESOURCE_ATTRIBUTES must be comma-separated, percent-encoded key=value pairs.');
  }
}

function normalizeMetricAttributes(attributes: MetricAttributes | undefined): Record<string, string | number | boolean> {
  if (attributes === undefined) {
    return {};
  }
  if (typeof attributes !== 'object' || attributes === null || Array.isArray(attributes)) {
    throw new TypeError('Metric attributes must be an object.');
  }
  const normalized: Record<string, string | number | boolean> = {};
  for (const [key, value] of Object.entries(attributes)) {
    if (key.trim().length === 0 || key.length > 250) {
      throw new TypeError('Metric attribute names must contain 1 through 250 characters.');
    }
    if (typeof value === 'number' && !Number.isFinite(value)) {
      throw new TypeError(`Metric attribute "${key}" must be finite.`);
    }
    if (typeof value !== 'string' && typeof value !== 'number' && typeof value !== 'boolean') {
      throw new TypeError(`Metric attribute "${key}" must be a string, finite number, or boolean.`);
    }
    normalized[key] = value;
  }
  return normalized;
}

function appendInfluxDbTags(metricName: string, attributes: MetricAttributes): string {
  const tags = Object.entries(attributes).map(([key, value]) => `${escapeInfluxTag(key)}=${escapeInfluxTag(String(value))}`);
  return tags.length === 0 ? metricName : metricName + ',' + tags.join(',');
}

function escapeInfluxTag(value: string): string {
  return value
    .replace(/\\/g, '\\\\')
    .replace(/,/g, '\\,')
    .replace(/=/g, '\\=')
    .replace(/ /g, '\\ ')
    .replace(/[\r\n]/g, '_');
}

function formatDogStatsDTags(attributes: MetricAttributes): string {
  const tags = Object.entries(attributes).map(([key, value]) => `${escapeDogStatsDTagKey(key)}:${escapeDogStatsDTagValue(String(value))}`);
  return tags.length === 0 ? '' : '|#' + tags.join(',');
}

function escapeDogStatsDTagKey(value: string): string {
  return value.replace(/[,:|\s]/g, '_');
}

function escapeDogStatsDTagValue(value: string): string {
  return value.replace(/[,|\r\n]/g, '_');
}

function isEnabled(value: string | undefined): boolean {
  const normalized = value?.trim().toLowerCase();
  return normalized === '1' || normalized === 'true' || normalized === 'yes' || normalized === 'on';
}

function readPositiveInteger(value: string | undefined, fallback: number, name: string): number {
  if (value === undefined) {
    return fallback;
  }
  const parsed = Number(value);
  if (!Number.isSafeInteger(parsed) || parsed < 1) {
    throw new RangeError(`${name} must be a positive safe integer.`);
  }
  return parsed;
}

function validateMetricName(name: string): void {
  if (
    typeof name !== 'string' ||
    name.length === 0 ||
    name.length > 250 ||
    !/^[A-Za-z0-9_.\-/]+$/.test(name)
  ) {
    throw new TypeError('Metric names must be 1 through 250 characters using letters, numbers, ".", "_", "-" or "/".');
  }
}

function validateOtelMetricName(name: string): void {
  if (typeof name !== 'string' || name.length === 0 || name.length > 255 || !/^[A-Za-z][A-Za-z0-9_.\-/]*$/.test(name)) {
    throw new TypeError('OpenTelemetry metric names must start with a letter, contain 1 through 255 valid characters, and use only letters, numbers, ".", "_", "-" or "/".');
  }
}

function validateCounterValue(value: number): void {
  validateFiniteValue(value, 'Counter value');
  if (value < 0) {
    throw new RangeError('Counter values must not be negative.');
  }
}

function validateFiniteValue(value: number, name: string): void {
  if (!Number.isFinite(value)) {
    throw new TypeError(name + ' must be finite.');
  }
}

function toError(error: unknown): Error {
  return error instanceof Error ? error : new Error(String(error));
}
