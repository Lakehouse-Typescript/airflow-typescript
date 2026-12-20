import type { AssetStateStoreAccessor, ConnectionResult, TaskFailure } from './types.js';
import { validatePartitionKey } from './partition-key.js';
import { setTimeout as sleep } from 'node:timers/promises';

export type JsonValue =
  | null
  | boolean
  | number
  | string
  | readonly JsonValue[]
  | { readonly [key: string]: JsonValue };

export interface TriggerSpecification {
  readonly type: string;
  readonly args: Readonly<Record<string, JsonValue>>;
}

export interface EventTriggerSpecification extends TriggerSpecification {
  readonly eventDriven: true;
}

export interface TriggerOptions {
  readonly timeoutMs?: number;
  readonly timeoutError?: Pick<TaskFailure, 'name' | 'message'>;
}

export interface TriggerRuntime {
  run(signal: AbortSignal, logs?: TriggerLogWriter): Promise<JsonValue>;
}

export interface TriggerLogWriter {
  write(message: string): Promise<boolean>;
}

export interface TriggerContext {
  getConnectionOrThrow(connectionId: string): Promise<ConnectionResult>;
  getExternalTaskStates?(query: import('./external-task-states.js').ExternalTaskStateQuery):
    Promise<import('./external-task-states.js').ExternalTaskStateSnapshot>;
  getDagRunState?(identity: import('./trigger-dag-run-types.js').DagRunIdentity): Promise<import('./types.js').DagRunState | null>;
}

export type TriggerFactory = (
  args: Readonly<Record<string, JsonValue>>,
  context?: TriggerContext,
) => TriggerRuntime;

export type EventTriggerValue = JsonValue | AssetTriggerEvent;

export interface EventTriggerRuntime {
  run(signal: AbortSignal, logs?: TriggerLogWriter): AsyncIterable<EventTriggerValue>;
}

export interface EventTriggerContext {
  readonly asset: Readonly<{ uri: string; name: string | null }>;
  readonly assetStateStore: AssetStateStoreAccessor;
}

export type EventTriggerFactory = (
  args: Readonly<Record<string, JsonValue>>,
  context?: EventTriggerContext,
) => EventTriggerRuntime;

export class TriggerRegistry {
  readonly #factories = new Map<string, TriggerFactory>();
  readonly #eventFactories = new Map<string, EventTriggerFactory>();

  register(type: string, factory: TriggerFactory): this {
    validateTriggerType(type);
    if (typeof factory !== 'function') {
      throw new TypeError('Trigger factory must be a function.');
    }
    this.#factories.set(type, factory);
    return this;
  }

  registerEvent(type: string, factory: EventTriggerFactory): this {
    validateTriggerType(type);
    if (typeof factory !== 'function') {
      throw new TypeError('Event trigger factory must be a function.');
    }
    this.#eventFactories.set(type, factory);
    return this;
  }

  has(type: string): boolean {
    return this.#factories.has(type);
  }

  hasEvent(type: string): boolean {
    return this.#eventFactories.has(type);
  }

  create(specification: TriggerSpecification, context?: TriggerContext): TriggerRuntime {
    const definition = normalizeTriggerSpecification(specification);
    const factory = this.#factories.get(definition.type);
    if (factory === undefined) {
      throw new Error(`Trigger type "${definition.type}" is not registered.`);
    }
    const runtime = factory(definition.args, context);
    if (typeof runtime !== 'object' || runtime === null || typeof runtime.run !== 'function') {
      throw new TypeError(`Trigger factory "${definition.type}" must return an object with a run method.`);
    }
    return runtime;
  }

  createEvent(specification: EventTriggerSpecification, context?: EventTriggerContext): EventTriggerRuntime {
    const definition = normalizeEventTriggerSpecification(specification);
    const factory = this.#eventFactories.get(definition.type);
    if (factory === undefined) {
      throw new Error(`Event trigger type "${definition.type}" is not registered.`);
    }
    const runtime = factory(definition.args, context);
    if (typeof runtime !== 'object' || runtime === null || typeof runtime.run !== 'function') {
      throw new TypeError(`Event trigger factory "${definition.type}" must return an object with a run method.`);
    }
    return runtime;
  }
}

export const defaultTriggerRegistry = new TriggerRegistry();

export function registerTrigger(type: string, factory: TriggerFactory): void {
  defaultTriggerRegistry.register(type, factory);
}

export function registerEventTrigger(type: string, factory: EventTriggerFactory): void {
  defaultTriggerRegistry.registerEvent(type, factory);
}

export function eventTrigger(
  type: string,
  args: Readonly<Record<string, JsonValue>> = {},
): EventTriggerSpecification {
  return normalizeEventTriggerSpecification({ type, args, eventDriven: true });
}

export function timeTrigger(at: Date | string): TriggerSpecification {
  const date = at instanceof Date ? new Date(at) : new Date(at);
  if (Number.isNaN(date.getTime())) {
    throw new TypeError('Time trigger date must be valid.');
  }
  return Object.freeze({
    type: 'time',
    args: Object.freeze({ fireAt: date.toISOString() }),
  });
}

export function normalizeTriggerSpecification(value: TriggerSpecification): TriggerSpecification {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) {
    throw new TypeError('A trigger specification must be an object.');
  }
  validateTriggerType(value.type);
  const args = cloneJsonObject(value.args, 'Trigger arguments');
  return Object.freeze({ type: value.type, args });
}

export function normalizeEventTriggerSpecification(
  value: EventTriggerSpecification,
): EventTriggerSpecification {
  if (typeof value !== 'object' || value === null || value.eventDriven !== true) {
    throw new TypeError('Asset watchers require an explicit event-driven trigger specification.');
  }
  const definition = normalizeTriggerSpecification(value);
  return Object.freeze({ ...definition, eventDriven: true });
}

export function cloneJsonValue(value: unknown, name: string): JsonValue {
  assertJsonValue(value, name, new Set());
  return JSON.parse(JSON.stringify(value)) as JsonValue;
}

export interface AssetTriggerEventOptions {
  readonly partitionKey?: string;
}

export class AssetTriggerEvent {
  readonly payload: JsonValue;
  readonly partitionKey: string | null;

  constructor(payload: JsonValue, options: AssetTriggerEventOptions = {}) {
    this.payload = cloneJsonValue(payload, 'Asset trigger event payload');
    const partitionKey = options.partitionKey;
    if (partitionKey !== undefined) validatePartitionKey(partitionKey);
    this.partitionKey = partitionKey ?? null;
    Object.freeze(this);
  }
}

export class TaskDeferralSignal extends Error {
  readonly specification: TriggerSpecification;
  readonly timeoutMs: number | null;
  readonly timeoutError: TaskFailure | null;

  constructor(specification: TriggerSpecification, options: TriggerOptions = {}) {
    super('Task deferred until its trigger fires.');
    this.name = 'TaskDeferralSignal';
    this.specification = normalizeTriggerSpecification(specification);
    const timeoutMs = options.timeoutMs;
    if (timeoutMs !== undefined && (!Number.isSafeInteger(timeoutMs) || timeoutMs < 1)) {
      throw new RangeError('Trigger timeoutMs must be a positive safe integer.');
    }
    const timeoutError = options.timeoutError;
    if (timeoutError !== undefined && (timeoutError === null || timeoutMs === undefined || typeof timeoutError.name !== 'string' ||
        timeoutError.name.length === 0 || typeof timeoutError.message !== 'string')) {
      throw new TypeError('A trigger timeout error requires a timeout, name and message.');
    }
    this.timeoutMs = timeoutMs ?? null;
    this.timeoutError = timeoutError === undefined ? null : Object.freeze({
      name: timeoutError.name, message: timeoutError.message, stack: null,
    });
  }
}

function validateTriggerType(type: string): void {
  if (typeof type !== 'string' || type.length === 0 || type.length > 250 || !/^[A-Za-z0-9_.-]+$/.test(type)) {
    throw new TypeError('Trigger type must be 1–250 characters using letters, numbers, ".", "_" or "-".');
  }
}

function cloneJsonObject(value: unknown, name: string): Readonly<Record<string, JsonValue>> {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) {
    throw new TypeError(`${name} must be a JSON object.`);
  }
  const prototype = Object.getPrototypeOf(value);
  if (prototype !== Object.prototype && prototype !== null) {
    throw new TypeError(`${name} must be a plain JSON object.`);
  }
  return cloneJsonValue(value, name) as Readonly<Record<string, JsonValue>>;
}

function assertJsonValue(value: unknown, name: string, ancestors: Set<object>): asserts value is JsonValue {
  if (value === null || typeof value === 'string' || typeof value === 'boolean') {
    return;
  }
  if (typeof value === 'number') {
    if (!Number.isFinite(value)) {
      throw new TypeError(`${name} must contain only finite numbers.`);
    }
    return;
  }
  if (typeof value !== 'object') {
    throw new TypeError(`${name} must be JSON serializable.`);
  }
  if (ancestors.has(value)) {
    throw new TypeError(`${name} must not contain a cycle.`);
  }
  ancestors.add(value);
  if (Array.isArray(value)) {
    for (const item of value) {
      assertJsonValue(item, name, ancestors);
    }
  } else {
    const prototype = Object.getPrototypeOf(value);
    if (prototype !== Object.prototype && prototype !== null) {
      throw new TypeError(`${name} must contain only plain JSON objects.`);
    }
    for (const [key, item] of Object.entries(value)) {
      assertJsonValue(item, `${name}.${key}`, ancestors);
    }
  }
  ancestors.delete(value);
}

defaultTriggerRegistry.register('time', (args) => {
  const fireAt = args.fireAt;
  if (typeof fireAt !== 'string' || Number.isNaN(Date.parse(fireAt))) {
    throw new TypeError('Time trigger requires a valid ISO fireAt date.');
  }
  const target = Date.parse(fireAt);
  return {
    async run(signal): Promise<JsonValue> {
      await waitUntil(target, signal);
      return Object.freeze({ triggeredAt: new Date().toISOString() });
    },
  };
});

/** @internal */
export async function waitUntil(timestamp: number, signal: AbortSignal): Promise<void> {
  if (!Number.isFinite(timestamp)) throw new TypeError('A time trigger requires a valid timestamp.');
  while (true) {
    signal.throwIfAborted();
    const remaining = timestamp - Date.now();
    if (remaining <= 0) return;
    await sleep(Math.min(remaining, 60_000), undefined, { signal });
  }
}

