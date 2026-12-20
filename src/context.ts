import { AsyncLocalStorage } from 'node:async_hooks';
import { format } from 'node:util';
import { Asset, AssetAlias, normalizeAssetExtra } from './assets.js';
import type { AssetEvent, AssetEventInput, AssetReference, OutletEventWriter } from './assets.js';
import { createTaskClient } from './task-client.js';
import type { TaskClientRuntime } from './task-client.js';
import type {
  TaskClientGetXComRequest,
  TaskClientSetXComRequest,
  TaskClientXComAccess,
} from './task-client.js';
import type { DagRun, TaskContext, TaskInstance, XCom } from './types.js';
import { validatePartitionKey } from './partition-mappers/base.js';
import { TaskDeferralSignal } from './triggers.js';
import type { JsonValue, TriggerOptions, TriggerSpecification } from './triggers.js';
import { isHITLResponse, isHITLResumeEvent, normalizeHITLRequest } from './hitl.js';
import type { HITLRequest, HITLResponse, HITLResumeEvent } from './hitl.js';
import type { TaskLoopContext } from './loops.js';
import { TaskSecretMasker } from './secret-masker.js';
import { setTaskDagRuntime } from './task-dag-runtime.js';
import type { TaskDagRuntime } from './task-dag-runtime.js';

interface ActiveTaskContext extends TaskContext {
  readonly writeTaskLog?: (stream: 'stdout' | 'stderr', content: string) => void;
}

const contextStorage = new AsyncLocalStorage<ActiveTaskContext>();
const renderedFieldWriters = new WeakMap<TaskContext, NonNullable<TaskContextOptions['onRenderedFields']>>();
const taskSecretMaskers = new WeakMap<TaskContext, TaskSecretMasker>();
const globalSecretMasker = new TaskSecretMasker();
const originalConsoleMethods = Object.freeze({
  debug: console.debug.bind(console) as (...args: unknown[]) => void,
  info: console.info.bind(console) as (...args: unknown[]) => void,
  log: console.log.bind(console) as (...args: unknown[]) => void,
  warn: console.warn.bind(console) as (...args: unknown[]) => void,
  error: console.error.bind(console) as (...args: unknown[]) => void,
});

for (const method of Object.keys(originalConsoleMethods) as (keyof typeof originalConsoleMethods)[]) {
  const original = originalConsoleMethods[method];
  const stream = method === 'warn' || method === 'error' ? 'stderr' : 'stdout';
  Object.defineProperty(console, method, {
    configurable: true,
    writable: true,
    value: (...args: unknown[]): void => {
      const context = contextStorage.getStore();
      const masker = context === undefined ? undefined : taskSecretMaskers.get(context);
      const masking = masker?.active || globalSecretMasker.active;
      const message = context?.writeTaskLog !== undefined || masking
        ? globalSecretMasker.mask(masker?.mask(format(...args)) ?? format(...args)) : null;
      if (context?.writeTaskLog !== undefined) {
        context.writeTaskLog(stream, message + '\n');
      }
      if (masking) original(message);
      else original(...args);
    },
  });
}

export interface TaskContextOptions {
  /** @internal */
  readonly taskDagRuntime?: TaskDagRuntime;
  readonly mappedGroupTaskIds?: readonly string[];
  readonly executionLease?: string | undefined;
  readonly signal?: AbortSignal;
  readonly reason?: string;
  readonly dagId: string;
  readonly runId: string;
  readonly taskId: string;
  readonly tryNumber: number;
  readonly mapIndex: number;
  readonly loop?: TaskLoopContext;
  readonly logicalDate: Date | null;
  readonly partitionKey: string | null;
  readonly partitionDate: Date | null;
  readonly dataIntervalStart: Date | null;
  readonly dataIntervalEnd: Date | null;
  readonly dagRun: DagRun;
  readonly previousSuccessfulDagRun?: DagRun | null;
  readonly taskInstance: TaskInstance;
  readonly templateVariables?: Record<string, unknown>;
  readonly params: Readonly<Record<string, unknown>>;
  readonly dagRunConf?: Readonly<Record<string, unknown>>;
  readonly xcomValues: Map<string, unknown>;
  readonly mappedTaskLengths: ReadonlyMap<string, number>;
  readonly xcomRuntime?: TaskXComRuntime;
  readonly taskClientRuntime?: TaskClientRuntime;
  readonly writeTaskLog?: (stream: 'stdout' | 'stderr', content: string) => void;
  readonly triggerEvent: JsonValue | undefined;
  readonly inletEvents?: Readonly<Record<string, readonly AssetEvent[]>>;
  readonly triggeringAssetEvents?: Readonly<Record<string, readonly AssetEvent[]>>;
  readonly outlets?: readonly AssetReference[];
  readonly outletEventExtras?: Map<string, Readonly<Record<string, unknown>>>;
  readonly outletAliasEvents?: Map<string, AssetEventInput>;
  readonly outletPartitionEvents?: Map<string, AssetEventInput>;
  readonly onExecutionMetadata?: (metadata: TaskExecutionMetadata) => void | Promise<void>;
  readonly onRenderedFields?: (fields: Readonly<Record<string, unknown>>) => void | Promise<void>;
}

export interface TaskExecutionMetadata {
  readonly hostname: string;
  readonly unixname: string | null;
  readonly pid: number;
}

export interface TaskXComRuntimeEntry {
  readonly mapIndex: number;
  readonly regionId: string | null;
  readonly regionIndex: number | null;
  readonly value: unknown;
}

export interface TaskXComRuntime {
  pull(
    taskId: string,
    key: string,
    regionId?: string | null,
    regionIndex?: number | null,
  ): Promise<readonly TaskXComRuntimeEntry[]>;
  push(key: string, value: unknown): Promise<void>;
}

export function createTaskContext(options: TaskContextOptions): TaskContext {
  let hitlRequestIndex = 0;
  const xcom: XCom = {
    pull<T = unknown>(taskId: string, key = 'return_value'): T | undefined {
      const entries = readCachedXComEntries(
        options.xcomValues,
        taskId,
        key,
        options.loop?.regionId,
        options.loop?.index,
      );
      const result = resolveTaskXComRead(
        entries,
        options.mappedTaskLengths,
        taskId,
        options.mappedGroupTaskIds?.includes(taskId) ? options.mapIndex : null,
        options.loop?.regionId,
        options.loop?.index,
      );
      return result.found ? structuredClone(result.value as T) : undefined;
    },
    async pullAsync<T = unknown>(taskId: string, key = 'return_value'): Promise<T | undefined> {
      if (options.xcomRuntime === undefined) {
        return xcom.pull<T>(taskId, key);
      }
      const entries = await options.xcomRuntime.pull(
        taskId,
        key,
        options.loop?.regionId,
        options.loop?.index,
      );
      const result = resolveTaskXComRead(
        entries,
        options.mappedTaskLengths,
        taskId,
        options.mappedGroupTaskIds?.includes(taskId) ? options.mapIndex : null,
        options.loop?.regionId,
        options.loop?.index,
      );
      return result.found ? structuredClone(result.value as T) : undefined;
    },
    push<T>(key: string, value: T): void {
      options.signal?.throwIfAborted();
      if (key.length === 0) {
        throw new TypeError('XCom keys must not be empty.');
      }
      options.xcomValues.set(
        xcomKey(options.taskId, options.mapIndex, key, options.loop?.regionId, options.loop?.index),
        structuredClone(value),
      );
    },
    async pushAsync<T>(key: string, value: T): Promise<void> {
      options.signal?.throwIfAborted();
      if (key.length === 0) {
        throw new TypeError('XCom keys must not be empty.');
      }
      const cloned = structuredClone(value);
      await options.xcomRuntime?.push(key, cloned);
      options.signal?.throwIfAborted();
      options.xcomValues.set(
        xcomKey(options.taskId, options.mapIndex, key, options.loop?.regionId, options.loop?.index),
        cloned,
      );
    },
  };

  const outlets = options.outlets ?? [];
  const xcomAccess: TaskClientXComAccess = {
    scope: {
      dagId: options.dagId,
      runId: options.runId,
      taskId: options.taskId,
      mapIndex: options.mapIndex,
      regionId: options.loop?.regionId ?? null,
      regionIndex: options.loop?.index ?? null,
    },
    async getXCom(request: TaskClientGetXComRequest): Promise<unknown | null> {
      const sameRun = request.dagId === options.dagId && request.runId === options.runId;
      const currentTask = sameRun && request.taskId === options.taskId;
      const hasMetadataXComReader = options.taskClientRuntime?.getXCom !== undefined;
      if (sameRun && (currentTask || !hasMetadataXComReader)) {
        const entries = options.xcomRuntime === undefined
          ? readCachedXComEntries(
              options.xcomValues,
              request.taskId,
              request.key,
              request.regionId,
              request.regionIndex,
            )
          : await options.xcomRuntime.pull(
              request.taskId,
              request.key,
              request.regionId,
              request.regionIndex,
            );
        const currentRunValue = resolveTaskXComRead(
          entries,
          options.mappedTaskLengths,
          request.taskId,
          request.mapIndex,
          request.regionId,
          request.regionIndex,
        );
        if (currentRunValue.found) {
          return structuredClone(currentRunValue.value);
        }
      }
      if (options.taskClientRuntime?.getXCom !== undefined) {
        return await options.taskClientRuntime.getXCom(request);
      }
      if (!sameRun || request.includePriorDates) {
        throw new Error('Reading XCom values outside the current run requires a metadata-backed task runtime.');
      }
      return null;
    },
    async setXCom(request: TaskClientSetXComRequest): Promise<void> {
      options.signal?.throwIfAborted();
      if (
        request.dagId === options.dagId &&
        request.runId === options.runId &&
        request.taskId === options.taskId &&
        request.mapIndex === options.mapIndex &&
        (request.regionId ?? null) === (options.loop?.regionId ?? null) &&
        (request.regionIndex ?? null) === (options.loop?.index ?? null)
      ) {
        await xcom.pushAsync(request.key, request.value);
        return;
      }
      if (options.taskClientRuntime?.setXCom === undefined) {
        throw new Error('Writing XCom values for another task instance requires a metadata-backed task runtime.');
      }
      await options.taskClientRuntime.setXCom(request);
    },
  };
  const masker = new TaskSecretMasker();
  const client = createTaskClient(options.taskClientRuntime, process.env, xcomAccess, (resource) => {
    if (resource.kind === 'variable') masker.registerVariable(resource.key, resource.value);
    else masker.registerConnection(resource.value);
  });
  const allowedOutletUris = new Set(outlets.filter((outlet): outlet is Asset => outlet instanceof Asset).map((asset) => asset.uri));
  const allowedAliasNames = new Set(outlets.filter((outlet): outlet is AssetAlias => outlet instanceof AssetAlias).map((alias) => alias.name));
  const outletEventExtras = options.outletEventExtras ?? new Map<string, Readonly<Record<string, unknown>>>();
  const outletAliasEvents = options.outletAliasEvents ?? new Map<string, AssetEventInput>();
  const outletPartitionEvents = options.outletPartitionEvents ?? new Map<string, AssetEventInput>();
  const getOutletUri = (asset: Asset | string): string => {
    const uri = asset instanceof Asset ? asset.uri : asset;
    if (!allowedOutletUris.has(uri)) {
      throw new TypeError(`Task "${options.taskId}" does not declare asset outlet "${uri}".`);
    }
    return uri;
  };
  const outletEvents: OutletEventWriter = Object.freeze({
    set(asset: Asset | string, extra: Readonly<Record<string, unknown>>): void {
      outletEventExtras.set(getOutletUri(asset), normalizeAssetExtra(extra, 'Asset event extra'));
    },
    get(asset: Asset | string): Readonly<Record<string, unknown>> | undefined {
      return outletEventExtras.get(getOutletUri(asset));
    },
    add(alias: AssetAlias | string, asset: Asset, extra: Readonly<Record<string, unknown>> = {}): void {
      const aliasName = alias instanceof AssetAlias ? alias.name : alias;
      if (!allowedAliasNames.has(aliasName)) {
        throw new TypeError(`Task "${options.taskId}" does not declare asset alias outlet "${aliasName}".`);
      }
      if (!(asset instanceof Asset)) {
        throw new TypeError('Asset alias events require a concrete Asset instance.');
      }
      const normalizedExtra = normalizeAssetExtra(extra, 'Asset event extra');
      const key = `${asset.uri}\u0000${canonicalAssetExtra(normalizedExtra)}`;
      const existing = outletAliasEvents.get(key);
      const aliases = new Set(existing?.aliases ?? []);
      aliases.add(aliasName);
      outletAliasEvents.set(key, Object.freeze({
        asset,
        aliases: Object.freeze([...aliases]),
        extra: normalizedExtra,
      }));
    },
    addPartitions(
      assetOrUri: Asset | string,
      partitionKeys: string | readonly string[],
      eventExtra?: Readonly<Record<string, unknown>>,
    ): void {
      const uri = assetOrUri instanceof Asset ? assetOrUri.uri : assetOrUri;
      if (typeof uri !== 'string' || !allowedOutletUris.has(uri)) {
        throw new TypeError(`Task "${options.taskId}" does not declare asset outlet "${String(uri)}".`);
      }
      const asset = outlets.find((outlet): outlet is Asset => outlet instanceof Asset && outlet.uri === uri);
      if (asset === undefined) {
        throw new TypeError(`Task "${options.taskId}" does not declare asset outlet "${uri}".`);
      }
      const extra = eventExtra === undefined ? undefined : normalizeAssetExtra(eventExtra, 'Asset event extra');
      for (const partitionKey of normalizePartitionKeys(partitionKeys)) {
        const key = `${asset.uri}\u0000${partitionKey}\u0000${canonicalAssetExtra(extra ?? {})}`;
        outletPartitionEvents.set(key, Object.freeze({
          asset,
          partitionKey,
          ...(extra === undefined ? {} : { extra }),
        }));
      }
    },
  });
  const freezeAssetEvents = (events: Readonly<Record<string, readonly AssetEvent[]>> | undefined) =>
    Object.freeze(Object.fromEntries(
      Object.entries(events ?? {}).map(([uri, values]) => [uri, Object.freeze([...values])]),
    ));
  const regionId = options.taskInstance.regionId ?? options.loop?.regionId ?? null;
  const regionIndex = options.taskInstance.regionIndex ?? options.loop?.index ?? null;
  const expandedTiCount = options.mappedTaskLengths.get(
    mappedTaskLengthKey(options.taskId, regionId, regionIndex),
  ) ?? (regionId === null ? options.mappedTaskLengths.get(options.taskId) : undefined) ?? null;
  const previousSuccessfulDagRun = options.previousSuccessfulDagRun ?? null;

  const context = Object.freeze({
    ...(options.signal === undefined ? {} : { signal: options.signal }),
    ...(options.reason === undefined ? {} : { reason: options.reason }),
    dagId: options.dagId,
    runId: options.runId,
    taskId: options.taskId,
    tryNumber: options.tryNumber,
    mapIndex: options.mapIndex,
    expandedTiCount,
    ...(options.loop === undefined ? {} : { loop: Object.freeze({ ...options.loop }) }),
    logicalDate: options.logicalDate === null ? null : new Date(options.logicalDate),
    partitionKey: options.partitionKey,
    partitionDate: options.partitionDate === null ? null : new Date(options.partitionDate),
    dataIntervalStart: options.dataIntervalStart === null ? null : new Date(options.dataIntervalStart),
    dataIntervalEnd: options.dataIntervalEnd === null ? null : new Date(options.dataIntervalEnd),
    dagRun: Object.freeze(structuredClone(options.dagRun)),
    prevDataIntervalStartSuccess: previousSuccessfulDagRun?.dataIntervalStart == null
      ? null
      : new Date(previousSuccessfulDagRun.dataIntervalStart),
    prevDataIntervalEndSuccess: previousSuccessfulDagRun?.dataIntervalEnd == null
      ? null
      : new Date(previousSuccessfulDagRun.dataIntervalEnd),
    prevStartDateSuccess: previousSuccessfulDagRun?.startDate == null
      ? null
      : new Date(previousSuccessfulDagRun.startDate),
    prevEndDateSuccess: previousSuccessfulDagRun?.endDate == null
      ? null
      : new Date(previousSuccessfulDagRun.endDate),
    taskInstance: Object.freeze(structuredClone(options.taskInstance)),
    templateVariables: options.templateVariables ?? {},
    params: Object.freeze(structuredClone(options.params)),
    dagRunConf: Object.freeze(structuredClone(options.dagRunConf ?? {})),
    xcom,
    client,
    async requestInput(request: HITLRequest): Promise<HITLResponse> {
      const requestIndex = ++hitlRequestIndex;
      if (isHITLResumeEvent(options.triggerEvent)) {
        const response = (options.triggerEvent as HITLResumeEvent).responses
          .find((entry) => entry.requestIndex === requestIndex);
        if (response?.error !== undefined) {
          const error = new Error(response.error);
          error.name = 'HITLTimeoutError';
          throw error;
        }
        if (isHITLResponse(response?.response)) {
          return structuredClone(response.response);
        }
      }
      const normalized = normalizeHITLRequest(request);
      const specification: TriggerSpecification = {
        type: 'airflow_typescript.hitl_wait',
        args: {
          requestIndex,
          request: normalized as unknown as JsonValue,
        },
      };
      throw new TaskDeferralSignal(specification);
    },
    triggerEvent: options.triggerEvent,
    inletEvents: freezeAssetEvents(options.inletEvents),
    triggeringAssetEvents: freezeAssetEvents(options.triggeringAssetEvents),
    outletEvents,
    writeTaskLog: options.writeTaskLog,
    defer(trigger: TriggerSpecification, deferOptions?: TriggerOptions): never {
      throw new TaskDeferralSignal(trigger, deferOptions);
    },
  }) as ActiveTaskContext;
  taskSecretMaskers.set(context, masker);
  if (options.taskDagRuntime !== undefined) setTaskDagRuntime(context, options.taskDagRuntime);
  if (options.onRenderedFields !== undefined) renderedFieldWriters.set(context, options.onRenderedFields);
  return context;
}

export function maskSecret(secret: unknown, name?: string): void {
  const context = contextStorage.getStore();
  const masker = (context === undefined ? undefined : taskSecretMaskers.get(context)) ?? globalSecretMasker;
  masker.add(secret, name);
}

/** @internal */
export function getTaskSecretValues(context: TaskContext): readonly string[] {
  return [...globalSecretMasker.values(), ...(taskSecretMaskers.get(context)?.values() ?? [])];
}

export async function recordRenderedTaskFields(context: TaskContext, fields: Readonly<Record<string, unknown>>): Promise<void> {
  await renderedFieldWriters.get(context)?.(fields);
}

export function getCurrentContext(): TaskContext {
  const context = contextStorage.getStore();
  if (context === undefined) {
    throw new Error('There is no active task context. Call this from inside a running task.');
  }
  return context;
}

export function getClient(): TaskContext['client'] {
  return getCurrentContext().client;
}

export function runWithTaskContext<T>(context: TaskContext, callback: () => T): T {
  return contextStorage.run(context as ActiveTaskContext, callback);
}

export function mappedTaskLengthKey(
  taskId: string,
  regionId: string | null = null,
  regionIndex: number | null = null,
): string {
  return `${taskId}\u0000${regionId ?? ''}\u0000${regionIndex ?? ''}`;
}

function xcomKey(
  taskId: string,
  mapIndex: number,
  key: string,
  regionId: string | null = null,
  regionIndex: number | null = null,
): string {
  return `${taskId}\u0000${regionId ?? ''}\u0000${regionIndex ?? ''}\u0000${mapIndex}\u0000${key}`;
}

function readCachedXComEntries(
  values: ReadonlyMap<string, unknown>,
  taskId: string,
  key: string,
  regionId?: string | null,
  regionIndex?: number | null,
): readonly TaskXComRuntimeEntry[] {
  const prefix = `${taskId}\u0000`;
  const entries: TaskXComRuntimeEntry[] = [];
  for (const [storedKey, value] of values) {
    if (!storedKey.startsWith(prefix)) {
      continue;
    }
    const regionIdSeparator = storedKey.indexOf('\u0000', prefix.length);
    const regionIndexSeparator = storedKey.indexOf('\u0000', regionIdSeparator + 1);
    const mapIndexSeparator = storedKey.indexOf('\u0000', regionIndexSeparator + 1);
    if (regionIdSeparator === -1 || regionIndexSeparator === -1 || mapIndexSeparator === -1 ||
        storedKey.slice(mapIndexSeparator + 1) !== key) {
      continue;
    }
    const storedRegionId = storedKey.slice(prefix.length, regionIdSeparator) || null;
    const storedRegionIndexValue = storedKey.slice(regionIdSeparator + 1, regionIndexSeparator);
    const storedRegionIndex = storedRegionIndexValue.length === 0 ? null : Number(storedRegionIndexValue);
    const mapIndex = Number(storedKey.slice(regionIndexSeparator + 1, mapIndexSeparator));
    if (Number.isSafeInteger(mapIndex) && mapIndex >= -1) {
      entries.push({ mapIndex, regionId: storedRegionId, regionIndex: storedRegionIndex, value });
    }
  }
  if (regionId === undefined || regionId === null) {
    return entries;
  }
  const scoped = entries.filter((entry) => entry.regionId === regionId && entry.regionIndex === regionIndex);
  return scoped.length > 0 ? scoped : entries.filter((entry) => entry.regionId === null);
}

function resolveTaskXComRead(
  entries: readonly TaskXComRuntimeEntry[],
  mappedTaskLengths: ReadonlyMap<string, number>,
  taskId: string,
  mapIndex: number | null,
  regionId: string | null | undefined,
  regionIndex: number | null | undefined,
): { readonly found: boolean; readonly value?: unknown } {
  const scopedEntries = regionId === undefined || regionId === null
    ? entries
    : entries.filter((entry) => entry.regionId === regionId && entry.regionIndex === regionIndex);
  const selectedEntries = scopedEntries.length > 0
    ? scopedEntries
    : regionId === undefined || regionId === null
      ? entries
      : entries.filter((entry) => entry.regionId === null);
  const loopRegions = regionId == null
    ? groupXComEntriesByRegion(selectedEntries, mappedTaskLengths, taskId)
    : [];
  if (loopRegions.length > 0) {
    return {
      found: true,
      value: loopRegions.map(({ regionId: currentRegionId, regionIndex: currentRegionIndex, entries: currentEntries }) =>
        resolveOneRegionXComRead(
          currentEntries,
          mappedTaskLengths,
          taskId,
          currentRegionId,
          currentRegionIndex,
          mapIndex,
        ).value,
      ),
    };
  }
  const hasScopedMapping = regionId != null &&
    mappedTaskLengths.has(mappedTaskLengthKey(taskId, regionId, regionIndex ?? null));
  const currentRegionId = selectedEntries[0]?.regionId ?? (hasScopedMapping ? regionId ?? null : null);
  const currentRegionIndex = selectedEntries[0]?.regionIndex ?? (hasScopedMapping ? regionIndex ?? null : null);
  return resolveOneRegionXComRead(
    selectedEntries,
    mappedTaskLengths,
    taskId,
    currentRegionId,
    currentRegionIndex,
    mapIndex,
  );
}

function resolveOneRegionXComRead(
  entries: readonly TaskXComRuntimeEntry[],
  mappedTaskLengths: ReadonlyMap<string, number>,
  taskId: string,
  regionId: string | null,
  regionIndex: number | null,
  mapIndex: number | null,
): { readonly found: boolean; readonly value?: unknown } {
  const mappedLength = mappedTaskLengths.get(mappedTaskLengthKey(taskId, regionId, regionIndex)) ??
    (regionId === null ? mappedTaskLengths.get(taskId) : undefined);
  if (mapIndex !== null) {
    const entry = entries.find((candidate) => candidate.mapIndex === mapIndex);
    return entry === undefined ? { found: false } : { found: true, value: entry.value };
  }
  const mapped = entries
    .filter((entry) => entry.mapIndex >= 0 && (mappedLength === undefined || entry.mapIndex < mappedLength))
    .sort((left, right) => left.mapIndex - right.mapIndex);
  if (mappedLength !== undefined || mapped.length > 0) {
    return { found: true, value: mapped.map((entry) => entry.value) };
  }
  const unmapped = entries.find((entry) => entry.mapIndex === -1);
  return unmapped === undefined
    ? { found: false }
    : { found: true, value: unmapped.value };
}

function groupXComEntriesByRegion(
  entries: readonly TaskXComRuntimeEntry[],
  mappedTaskLengths: ReadonlyMap<string, number>,
  taskId: string,
): readonly { readonly regionId: string; readonly regionIndex: number; readonly entries: readonly TaskXComRuntimeEntry[] }[] {
  const grouped = new Map<string, { regionId: string; regionIndex: number; entries: TaskXComRuntimeEntry[] }>();
  for (const entry of entries) {
    if (entry.regionId === null || entry.regionIndex === null) {
      continue;
    }
    const key = `${entry.regionId}\u0000${entry.regionIndex}`;
    let group = grouped.get(key);
    if (group === undefined) {
      group = { regionId: entry.regionId, regionIndex: entry.regionIndex, entries: [] };
      grouped.set(key, group);
    }
    group.entries.push(entry);
  }
  const prefix = `${taskId}\u0000`;
  for (const key of mappedTaskLengths.keys()) {
    if (!key.startsWith(prefix)) continue;
    const parts = key.slice(prefix.length).split('\u0000');
    const regionId = parts[0];
    const regionIndex = Number(parts[1]);
    if (!regionId || parts.length !== 2 || !Number.isSafeInteger(regionIndex) || regionIndex < 1) continue;
    const regionKey = `${regionId}\u0000${regionIndex}`;
    if (!grouped.has(regionKey)) {
      grouped.set(regionKey, { regionId, regionIndex, entries: [] });
    }
  }
  return [...grouped.values()].sort((left, right) => left.regionIndex - right.regionIndex);
}

function canonicalAssetExtra(value: unknown): string {
  if (Array.isArray(value)) {
    return `[${value.map(canonicalAssetExtra).join(',')}]`;
  }
  if (typeof value === 'object' && value !== null) {
    return `{${Object.keys(value).sort().map((key) => `${JSON.stringify(key)}:${canonicalAssetExtra((value as Record<string, unknown>)[key])}`).join(',')}}`;
  }
  return JSON.stringify(value);
}

function normalizePartitionKeys(partitionKeys: string | readonly string[]): readonly string[] {
  if (typeof partitionKeys !== 'string' && !Array.isArray(partitionKeys)) {
    throw new TypeError('Asset partition events require one partition key or a list of keys.');
  }
  const keys = typeof partitionKeys === 'string' ? [partitionKeys] : partitionKeys;
  const unique = new Set<string>();
  for (const partitionKey of keys) {
    validatePartitionKey(partitionKey);
    unique.add(partitionKey);
  }
  return Object.freeze([...unique]);
}
