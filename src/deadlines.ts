import type { DagRun } from './types.js';

export type DeadlineReferenceDefinition =
  | { readonly kind: 'dagrun_queued_at' }
  | { readonly kind: 'dagrun_logical_date' }
  | { readonly kind: 'fixed_datetime'; readonly datetime: string }
  | { readonly kind: 'average_runtime'; readonly maxRuns: number; readonly minRuns: number };

export interface DeadlineAlertDefinition {
  readonly name: string;
  readonly reference: DeadlineReferenceDefinition;
  readonly intervalMs: number;
  readonly callbackKind: 'sync' | 'async';
  readonly kwargs?: Readonly<Record<string, unknown>>;
  readonly executor?: string | null;
  readonly queue?: string;
}

export interface DeadlineRunContext {
  readonly dag_run: DagRun;
  readonly deadline: Readonly<{
    name: string;
    deadline_time: Date;
  }>;
}

export function createDeadlineRunContext(
  dagRun: DagRun, deadline: { readonly name: string; readonly deadlineAt: Date | null },
): DeadlineRunContext {
  if (deadline.deadlineAt === null) {
    throw new TypeError(`Deadline "${deadline.name}" has no resolved deadline time.`);
  }
  return Object.freeze({
    dag_run: dagRun,
    deadline: Object.freeze({ name: deadline.name, deadline_time: new Date(deadline.deadlineAt) }),
  });
}

export type DeadlineCallbackInvocation = Readonly<Record<string, unknown>> & {
  readonly context: DeadlineRunContext;
};

export type DeadlineCallbackFunction = (invocation: DeadlineCallbackInvocation) => unknown | Promise<unknown>;

export interface DeadlineCallbackOptions {
  readonly kwargs?: Readonly<Record<string, unknown>>;
}

export interface SyncCallbackOptions extends DeadlineCallbackOptions {
  readonly executor?: string | null;
}

export interface AsyncCallbackOptions extends DeadlineCallbackOptions {
  readonly queue?: string;
}

export class SyncCallback {
  readonly kind = 'sync' as const;
  readonly callback: DeadlineCallbackFunction;
  readonly kwargs: Readonly<Record<string, unknown>>;
  readonly executor: string | null;

  constructor(callback: DeadlineCallbackFunction, options: SyncCallbackOptions = {}) {
    if (typeof callback !== 'function') {
      throw new TypeError('SyncCallback requires a callback function.');
    }
    this.callback = callback;
    this.kwargs = normalizeDeadlineCallbackKwargs(options.kwargs, 'SyncCallback');
    this.executor = normalizeOptionalDeadlineString(options.executor, 'SyncCallback executor');
    Object.freeze(this);
  }
}

export class AsyncCallback {
  readonly kind = 'async' as const;
  readonly callback: DeadlineCallbackFunction;
  readonly kwargs: Readonly<Record<string, unknown>>;
  readonly queue: string;

  constructor(callback: DeadlineCallbackFunction, options: AsyncCallbackOptions = {}) {
    if (typeof callback !== 'function') {
      throw new TypeError('AsyncCallback requires a callback function.');
    }
    this.callback = callback;
    this.kwargs = normalizeDeadlineCallbackKwargs(options.kwargs, 'AsyncCallback');
    this.queue = normalizeOptionalDeadlineString(options.queue, 'AsyncCallback queue') ?? 'default';
    Object.freeze(this);
  }
}

export type DeadlineCallback = SyncCallback | AsyncCallback;

export const DeadlineReference = Object.freeze({
  DAGRUN_QUEUED_AT: Object.freeze({ kind: 'dagrun_queued_at' } as const),
  DAGRUN_LOGICAL_DATE: Object.freeze({ kind: 'dagrun_logical_date' } as const),
  FIXED_DATETIME(datetime: Date): DeadlineReferenceDefinition {
    if (!(datetime instanceof Date) || Number.isNaN(datetime.getTime())) {
      throw new TypeError('Deadline FIXED_DATETIME requires a valid Date.');
    }
    return Object.freeze({ kind: 'fixed_datetime', datetime: datetime.toISOString() });
  },
  AVERAGE_RUNTIME(options: AverageRuntimeReferenceOptions = {}): DeadlineReferenceDefinition {
    const maxRuns = options.maxRuns ?? 10;
    const minRuns = options.minRuns ?? maxRuns;
    if (!Number.isSafeInteger(maxRuns) || maxRuns < 1) {
      throw new RangeError('Deadline AVERAGE_RUNTIME maxRuns must be a positive safe integer.');
    }
    if (!Number.isSafeInteger(minRuns) || minRuns < 1 || minRuns > maxRuns) {
      throw new RangeError('Deadline AVERAGE_RUNTIME minRuns must be from 1 through maxRuns.');
    }
    return Object.freeze({ kind: 'average_runtime', maxRuns, minRuns });
  },
});

export interface AverageRuntimeReferenceOptions {
  readonly maxRuns?: number;
  readonly minRuns?: number;
}

export interface DeadlineAlertOptions {
  readonly name?: string;
  readonly reference: DeadlineReferenceDefinition;
  readonly intervalMs: number;
  readonly callback: DeadlineCallback;
}

export class DeadlineAlert {
  readonly name: string | null;
  readonly reference: DeadlineReferenceDefinition;
  readonly intervalMs: number;
  readonly callback: DeadlineCallback;

  constructor(options: DeadlineAlertOptions) {
    this.name = normalizeDeadlineName(options.name);
    this.reference = normalizeDeadlineReference(options.reference);
    if (!Number.isSafeInteger(options.intervalMs) || Math.abs(options.intervalMs) > 8_640_000_000_000_000) {
      throw new RangeError('Deadline intervalMs must be a safe integer; negative values are supported.');
    }
    if (
      this.reference.kind === 'fixed_datetime' &&
      Number.isNaN(new Date(new Date(this.reference.datetime).getTime() + options.intervalMs).getTime())
    ) {
      throw new RangeError('Deadline fixed datetime plus intervalMs must be a supported date.');
    }
    this.intervalMs = options.intervalMs;
    if (!(options.callback instanceof SyncCallback) && !(options.callback instanceof AsyncCallback)) {
      throw new TypeError('Deadline callback must be a SyncCallback or AsyncCallback.');
    }
    this.callback = options.callback;
    Object.freeze(this);
  }

  /** @internal */
  withName(name: string): DeadlineAlert {
    return new DeadlineAlert({
      name,
      reference: this.reference,
      intervalMs: this.intervalMs,
      callback: this.callback,
    });
  }

  /** @internal */
  toDefinition(name: string): DeadlineAlertDefinition {
    return Object.freeze({
      name,
      reference: this.reference,
      intervalMs: this.intervalMs,
      callbackKind: this.callback.kind,
      kwargs: this.callback.kwargs,
      ...(this.callback.kind === 'sync'
        ? { executor: this.callback.executor }
        : { queue: this.callback.queue }),
    });
  }
}

export function normalizeDeadlineAlerts(
  value: DeadlineAlert | readonly DeadlineAlert[] | null | undefined,
): readonly DeadlineAlert[] {
  if (value === undefined || value === null) {
    return Object.freeze([]);
  }
  const alerts = Array.isArray(value) ? value : [value];
  if (alerts.some((alert) => !(alert instanceof DeadlineAlert))) {
    throw new TypeError('DAG deadline must contain DeadlineAlert instances.');
  }
  const names = new Set<string>();
  return Object.freeze(alerts.map((alert, index) => {
    const name = alert.name ?? `deadline_${index + 1}`;
    if (names.has(name)) {
      throw new TypeError(`DAG deadline name "${name}" is registered more than once.`);
    }
    names.add(name);
    return alert.name === name ? alert : alert.withName(name);
  }));
}

function normalizeDeadlineName(value: string | undefined): string | null {
  if (value === undefined) {
    return null;
  }
  if (typeof value !== 'string' || value.trim().length === 0 || value.length > 250) {
    throw new TypeError('Deadline name must contain from 1 through 250 characters.');
  }
  return value;
}

function normalizeOptionalDeadlineString(value: string | null | undefined, label: string): string | null {
  if (value === undefined || value === null) {
    return null;
  }
  if (typeof value !== 'string' || value.trim().length === 0 || value.length > 250) {
    throw new TypeError(`${label} must contain from 1 through 250 characters or be null.`);
  }
  return value;
}

function normalizeDeadlineReference(value: DeadlineReferenceDefinition): DeadlineReferenceDefinition {
  if (value === null || typeof value !== 'object') {
    throw new TypeError('Deadline reference must be a DeadlineReference value.');
  }
  switch (value.kind) {
    case 'dagrun_queued_at':
    case 'dagrun_logical_date':
      return Object.freeze({ kind: value.kind });
    case 'fixed_datetime': {
      const date = new Date(value.datetime);
      if (Number.isNaN(date.getTime())) {
        throw new TypeError('Deadline fixed datetime must be a valid timestamp.');
      }
      return Object.freeze({ kind: 'fixed_datetime', datetime: date.toISOString() });
    }
    case 'average_runtime': {
      const maxRuns = value.maxRuns;
      const minRuns = value.minRuns;
      if (!Number.isSafeInteger(maxRuns) || maxRuns < 1 ||
          !Number.isSafeInteger(minRuns) || minRuns < 1 || minRuns > maxRuns) {
        throw new RangeError('Deadline average runtime reference requires valid maxRuns and minRuns.');
      }
      return Object.freeze({ kind: 'average_runtime', maxRuns, minRuns });
    }
    default:
      throw new TypeError('Deadline reference kind is not supported.');
  }
}

function normalizeDeadlineCallbackKwargs(
  value: Readonly<Record<string, unknown>> | undefined,
  label: string,
): Readonly<Record<string, unknown>> {
  if (value === undefined) {
    return Object.freeze({});
  }
  if (value === null || typeof value !== 'object' || Array.isArray(value)) {
    throw new TypeError(`${label} kwargs must be an object map.`);
  }
  if (Object.hasOwn(value, 'context')) {
    throw new TypeError(`${label} kwargs cannot contain the reserved "context" key.`);
  }
  return Object.freeze(Object.fromEntries(Object.entries(value)));
}
