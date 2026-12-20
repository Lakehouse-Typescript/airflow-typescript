import { createTaskContext, runWithTaskContext } from '../context.js';
import type { TaskContextOptions, TaskExecutionMetadata } from '../context.js';
import { Asset, AssetWatcher } from '../assets.js';
import type { AssetDefinition, AssetEventInput } from '../assets.js';
import { PokeReturnValue, TaskFailedError, TaskInstanceLostError, TaskSkippedError } from '../task.js';
import { getRemoteTaskErrorClassNames, setRemoteTaskErrorClassNames } from '../retry-policy.js';
import type { RetryDecision } from '../retry-policy.js';
import { TaskDeferralSignal } from '../triggers.js';
import type { Task } from '../task.js';
import type { DAG } from '../dag.js';
import type { DeadlineRunContext } from '../deadlines.js';
import type { ExternalTaskStateQuery } from '../external-task-states.js';
import type { DagRunIdentity, TriggerDagRunRequest } from '../trigger-dag-run-types.js';
import type {
  AssetStateStoreIdentifier,
  TaskClientGetXComRequest,
  TaskClientSetXComRequest,
} from '../task-client.js';
import { currentTaskExecutionMetadata } from './task-execution-metadata.js';

export interface TaskRunner {
  readonly waitsForCancellation?: boolean;
  readonly runsPinnedBundleCode?: boolean;
  readonly supportsMultiTeam?: boolean;
  run(
    task: Task<unknown>,
    context: TaskContextOptions,
    arguments_: Readonly<Record<string, unknown>>,
    signal?: AbortSignal,
    executorName?: string,
  ): Promise<unknown>;
  runTaskCallbacks?(
    task: Task<unknown>,
    callbackType: TaskCallbackType,
    context: TaskContextOptions,
    signal?: AbortSignal,
    executorName?: string,
  ): Promise<void>;
  runDagCallbacks?(
    dag: DAG,
    task: Task<unknown>,
    callbackType: DagCallbackType,
    context: TaskContextOptions,
    signal?: AbortSignal,
    executorName?: string,
  ): Promise<void>;
  runRetryPolicy?(
    task: Task<unknown>,
    exception: Error,
    tryNumber: number,
    maxTries: number,
    context: TaskContextOptions,
    signal?: AbortSignal,
    executorName?: string,
  ): Promise<RetryDecision>;
  renderMapIndex?(
    task: Task<unknown>,
    context: TaskContextOptions,
    arguments_: Readonly<Record<string, unknown>>,
    signal?: AbortSignal,
    executorName?: string,
  ): Promise<string | null>;
  runDeadlineCallback?(
    dag: DAG,
    deadlineName: string,
    context: DeadlineRunContext,
    signal?: AbortSignal,
    executorName?: string,
  ): Promise<void>;
  runAsyncDeadlineCallback?(
    dag: DAG,
    deadlineName: string,
    context: DeadlineRunContext,
    signal?: AbortSignal,
    executorName?: string,
  ): Promise<void>;
}

export type TaskCallbackType = 'execute' | 'success' | 'failure' | 'retry' | 'skipped';
export type DagCallbackType = 'success' | 'failure';

export { TaskExecutionCancelledError } from '../error-definitions.js';

export class InlineTaskRunner implements TaskRunner {
  readonly supportsMultiTeam = true;
  async run(
    task: Task<unknown>,
    contextOptions: TaskContextOptions,
    arguments_: Readonly<Record<string, unknown>>,
    signal?: AbortSignal,
  ): Promise<unknown> {
    await contextOptions.onExecutionMetadata?.(currentTaskExecutionMetadata());
    const context = createTaskContext({
      ...contextOptions,
      ...(signal === undefined ? {} : { signal }),
    });
    return runWithTaskContext(context, () => task.invokeWithArguments(context, arguments_));
  }

  async runDeadlineCallback(dag: DAG, deadlineName: string, context: DeadlineRunContext): Promise<void> {
    const alert = dag.deadline.find((candidate) => candidate.name === deadlineName);
    if (alert === undefined || alert.callback.kind !== 'sync') {
      throw new Error(`Synchronous deadline callback "${deadlineName}" was not found in DAG "${dag.dagId}".`);
    }
    await alert.callback.callback({ ...alert.callback.kwargs, context });
  }
}

export const inlineTaskRunner: TaskRunner = Object.freeze(new InlineTaskRunner());

export interface SerializedAssetEventInput {
  readonly asset: AssetDefinition;
  readonly aliases?: readonly string[];
  readonly eventId?: string;
  readonly extra?: Readonly<Record<string, unknown>>;
  readonly timestamp?: Date;
  readonly partitionKey?: string | null;
  readonly partitionDate?: Date | null;
  readonly sourceDagId?: string | null;
  readonly sourceTeamName?: string | null;
  readonly sourceRunId?: string | null;
  readonly sourceTaskId?: string | null;
  readonly sourceMapIndex?: number | null;
  readonly sourceTaskInstanceId?: string | null;
  readonly sourceRegionId?: string | null;
  readonly sourceRegionIndex?: number | null;
}

export interface TaskWorkerContextChanges {
  readonly xcomEntries: readonly (readonly [string, unknown])[];
  readonly templateVariables: readonly (readonly [string, unknown])[];
  readonly outletEventExtras: readonly (readonly [string, Readonly<Record<string, unknown>>])[];
  readonly outletAliasEvents: readonly (readonly [string, SerializedAssetEventInput])[];
  readonly outletPartitionEvents: readonly (readonly [string, SerializedAssetEventInput])[];
}

export interface TaskWorkerError {
  readonly name: string;
  readonly message: string;
  readonly stack?: string;
  readonly data?: unknown;
  readonly classNames?: readonly string[];
  readonly properties?: Readonly<Record<string, unknown>>;
}

export type TaskWorkerResult =
  | { readonly type: 'value'; readonly value: unknown }
  | { readonly type: 'poke_return_value'; readonly isDone: boolean; readonly xcomValue: unknown };

export interface TaskWorkerRequest {
  readonly type: 'task';
  readonly source: import('../dag-directory.js').DagTaskSourceDescriptor;
  readonly dagId: string;
  readonly taskId: string;
  readonly context: Omit<
    TaskContextOptions,
    'outlets' | 'outletEventExtras' | 'outletAliasEvents' | 'outletPartitionEvents' |
    'xcomRuntime' | 'taskClientRuntime' | 'writeTaskLog' | 'onExecutionMetadata' | 'onRenderedFields' | 'taskDagRuntime'
  >;
  readonly arguments_: Readonly<Record<string, unknown>>;
  readonly xcomRuntimeEnabled: boolean;
  readonly taskClientRuntimeEnabled: boolean;
  readonly renderedFieldsEnabled?: boolean;
}

export interface TaskCallbackWorkerRequest {
  readonly type: 'task_callback';
  readonly source: import('../dag-directory.js').DagTaskSourceDescriptor;
  readonly dagId: string;
  readonly taskId: string;
  readonly callbackType: TaskCallbackType;
  readonly context: TaskWorkerRequest['context'];
  readonly xcomRuntimeEnabled: boolean;
  readonly taskClientRuntimeEnabled: boolean;
}

export interface DagCallbackWorkerRequest {
  readonly type: 'dag_callback';
  readonly source: import('../dag-directory.js').DagTaskSourceDescriptor;
  readonly dagId: string;
  readonly taskId: string;
  readonly callbackType: DagCallbackType;
  readonly context: TaskWorkerRequest['context'];
  readonly xcomRuntimeEnabled: boolean;
  readonly taskClientRuntimeEnabled: boolean;
}

export interface RetryPolicyWorkerRequest {
  readonly type: 'retry_policy';
  readonly source: import('../dag-directory.js').DagTaskSourceDescriptor;
  readonly dagId: string;
  readonly taskId: string;
  readonly error: TaskWorkerError;
  readonly tryNumber: number;
  readonly maxTries: number;
  readonly context: TaskWorkerRequest['context'];
  readonly xcomRuntimeEnabled: boolean;
  readonly taskClientRuntimeEnabled: boolean;
}

export interface RenderMapIndexWorkerRequest extends Omit<TaskWorkerRequest, 'type' | 'arguments_'> {
  readonly type: 'render_map_index';
  readonly arguments_: Readonly<Record<string, unknown>>;
}

interface DeadlineCallbackWorkerRequestBase {
  readonly source: import('../dag-directory.js').DagTaskSourceDescriptor;
  readonly dagId: string;
  readonly deadlineName: string;
  readonly context: DeadlineRunContext;
}

export type DeadlineCallbackWorkerRequest =
  | (DeadlineCallbackWorkerRequestBase & { readonly type: 'deadline_callback' })
  | (DeadlineCallbackWorkerRequestBase & { readonly type: 'async_deadline_callback' });

export type TaskWorkerExecutionRequest =
  | TaskWorkerRequest
  | TaskCallbackWorkerRequest
  | DagCallbackWorkerRequest
  | RetryPolicyWorkerRequest
  | RenderMapIndexWorkerRequest
  | DeadlineCallbackWorkerRequest;

export interface TaskWorkerAbortRequest {
  readonly type: 'abort_task';
  readonly error: { readonly name: string; readonly message: string };
}

export type TaskWorkerReply =
  | {
      readonly ok: true;
      readonly result: TaskWorkerResult;
      readonly changes: TaskWorkerContextChanges;
      readonly executionMetadata?: TaskExecutionMetadata;
    }
  | {
      readonly ok: false;
      readonly error: TaskWorkerError;
      readonly changes: TaskWorkerContextChanges;
      readonly executionMetadata?: TaskExecutionMetadata;
    };

export function serializeTaskWorkerResult(result: unknown): TaskWorkerResult {
  if (result instanceof PokeReturnValue || (
    typeof result === 'object' && result !== null &&
    result.constructor?.name === 'PokeReturnValue' &&
    'isDone' in result && typeof result.isDone === 'boolean' && 'xcomValue' in result
  )) {
    const value = result as PokeReturnValue<unknown>;
    return { type: 'poke_return_value', isDone: value.isDone, xcomValue: value.xcomValue };
  }
  return { type: 'value', value: result };
}

export function hydrateTaskWorkerResult(result: TaskWorkerResult): unknown {
  return result.type === 'poke_return_value'
    ? new PokeReturnValue(result.isDone, result.xcomValue)
    : result.value;
}

export function serializeTaskWorkerError(error: unknown): TaskWorkerError {
  const candidate = error instanceof Error ? error : new Error(String(error));
  const classNames = [
    ...new Set([...getRemoteTaskErrorClassNames(candidate), ...getTaskErrorClassNames(candidate)]),
  ];
  const properties = getSerializableTaskErrorProperties(candidate);
  const metadata = {
    ...(classNames.length === 0 ? {} : { classNames }),
    ...(Object.keys(properties).length === 0 ? {} : { properties }),
  };
  if (candidate.name === 'TaskDeferralSignal' && 'specification' in candidate) {
    const signal = candidate as Error & {
      readonly specification: ConstructorParameters<typeof TaskDeferralSignal>[0];
      readonly timeoutMs: number | null;
      readonly timeoutError: import('../types.js').TaskFailure | null;
    };
    return {
      name: candidate.name,
      message: candidate.message,
      ...(candidate.stack === undefined ? {} : { stack: candidate.stack }),
      ...metadata,
      data: { specification: signal.specification, timeoutMs: signal.timeoutMs, timeoutError: signal.timeoutError },
    };
  }
  return {
    name: candidate.name,
    message: candidate.message,
    ...(candidate.stack === undefined ? {} : { stack: candidate.stack }),
    ...metadata,
  };
}

export type TaskRuntimeApiRequest =
  | { readonly operation: 'rendered_fields'; readonly fields: Readonly<Record<string, unknown>> }
  | {
      readonly operation: 'xcom_pull';
      readonly taskId: string;
      readonly key: string;
      readonly regionId?: string | null;
      readonly regionIndex?: number | null;
    }
  | { readonly operation: 'xcom_push'; readonly key: string; readonly value: unknown }
  | { readonly operation: 'xcom_get'; readonly request: TaskClientGetXComRequest }
  | { readonly operation: 'xcom_set'; readonly request: TaskClientSetXComRequest }
  | { readonly operation: 'variable_get'; readonly key: string }
  | { readonly operation: 'variable_set'; readonly key: string; readonly value: string; readonly description?: string | null }
  | { readonly operation: 'variable_delete'; readonly key: string }
  | { readonly operation: 'connection_get'; readonly connId: string }
  | { readonly operation: 'external_task_states'; readonly query: ExternalTaskStateQuery }
  | { readonly operation: 'trigger_dag_run'; readonly request: TriggerDagRunRequest }
  | { readonly operation: 'dag_run_state'; readonly identity: DagRunIdentity }
  | { readonly operation: 'task_state_get'; readonly key: string }
  | { readonly operation: 'task_state_has'; readonly key: string }
  | { readonly operation: 'task_state_set'; readonly key: string; readonly value: unknown; readonly expiresAt: string | null | 'default' }
  | { readonly operation: 'task_state_delete'; readonly key: string }
  | { readonly operation: 'task_state_clear' }
  | { readonly operation: 'asset_state_get'; readonly asset: AssetStateStoreIdentifier; readonly key: string }
  | { readonly operation: 'asset_state_has'; readonly asset: AssetStateStoreIdentifier; readonly key: string }
  | { readonly operation: 'asset_state_set'; readonly asset: AssetStateStoreIdentifier; readonly key: string; readonly value: unknown }
  | { readonly operation: 'asset_state_delete'; readonly asset: AssetStateStoreIdentifier; readonly key: string }
  | { readonly operation: 'asset_state_clear'; readonly asset: AssetStateStoreIdentifier };

export type TaskRuntimeApiHandler = (request: TaskRuntimeApiRequest) => Promise<unknown>;

export type TaskWorkerIpcMessage =
  | { readonly type: 'task_reply'; readonly reply: TaskWorkerReply }
  | { readonly type: 'runtime_request'; readonly requestId: string; readonly request: TaskRuntimeApiRequest };

export type TaskWorkerIpcResponse =
  | { readonly type: 'runtime_response'; readonly requestId: string; readonly ok: true; readonly value: unknown }
  | {
      readonly type: 'runtime_response';
      readonly requestId: string;
      readonly ok: false;
      readonly error: { readonly name: string; readonly message: string };
    };

const builtInTaskWorkerErrorTypes: Readonly<Record<string, ErrorConstructor>> = Object.freeze({
  EvalError, RangeError, ReferenceError, SyntaxError, TypeError, URIError,
});

export function hydrateTaskWorkerError(error: TaskWorkerError): Error {
  let hydrated: Error;
  if (error.name === 'TaskDeferralSignal' && typeof error.data === 'object' && error.data !== null) {
    const data = error.data as {
      specification?: ConstructorParameters<typeof TaskDeferralSignal>[0];
      timeoutMs?: number | null;
      timeoutError?: import('../types.js').TaskFailure | null;
    };
    hydrated = new TaskDeferralSignal(
      data.specification!,
      {
        ...(data.timeoutMs == null ? {} : { timeoutMs: data.timeoutMs }),
        ...(data.timeoutError == null ? {} : { timeoutError: data.timeoutError }),
      },
    );
  } else if (error.name === 'TaskSkippedError') {
    hydrated = new TaskSkippedError(error.message);
  } else if (error.name === 'TaskFailedError') {
    hydrated = new TaskFailedError(error.message);
  } else if (error.name === 'TaskInstanceLostError') {
    hydrated = new TaskInstanceLostError(error.message);
  } else {
    const className = error.classNames?.find((name) => Object.hasOwn(builtInTaskWorkerErrorTypes, name));
    const ErrorType = className === undefined ? Error : builtInTaskWorkerErrorTypes[className]!;
    hydrated = new ErrorType(error.message);
    hydrated.name = error.name;
  }
  if (error.stack !== undefined) {
    hydrated.stack = error.stack;
  }
  if (error.properties !== undefined) {
    for (const [key, value] of Object.entries(error.properties)) {
      if (key === '__proto__' || key === 'constructor' || key === 'prototype') {
        continue;
      }
      Object.defineProperty(hydrated, key, {
        configurable: true,
        enumerable: true,
        writable: true,
        value,
      });
    }
  }
  if (error.classNames !== undefined) {
    setRemoteTaskErrorClassNames(hydrated, error.classNames);
  }
  return hydrated;
}

function getTaskErrorClassNames(error: Error): readonly string[] {
  const names: string[] = [];
  let prototype: object | null = Object.getPrototypeOf(error);
  while (prototype !== null && prototype !== Object.prototype) {
    const constructor = Object.prototype.hasOwnProperty.call(prototype, 'constructor')
      ? (prototype as { constructor?: unknown }).constructor
      : undefined;
    if (typeof constructor === 'function' && constructor.name.length > 0 && !names.includes(constructor.name)) {
      names.push(constructor.name);
    }
    prototype = Object.getPrototypeOf(prototype);
  }
  return Object.freeze(names);
}

function getSerializableTaskErrorProperties(error: Error): Readonly<Record<string, unknown>> {
  const properties: Record<string, unknown> = {};
  const descriptors = Object.getOwnPropertyDescriptors(error);
  for (const [key, descriptor] of Object.entries(descriptors)) {
    if (
      key === 'name' || key === 'message' || key === 'stack' ||
      key === '__proto__' || key === 'constructor' || key === 'prototype' ||
      !descriptor.enumerable || !Object.prototype.hasOwnProperty.call(descriptor, 'value')
    ) {
      continue;
    }
    try {
      const serialized = JSON.stringify(descriptor.value);
      if (serialized !== undefined) {
        properties[key] = JSON.parse(serialized) as unknown;
      }
    } catch {
      continue;
    }
  }
  return Object.freeze(properties);
}

export function collectTaskWorkerContextChanges(context: TaskContextOptions): TaskWorkerContextChanges {
  const prefix = taskWorkerXComPrefix(context);
  return {
    xcomEntries: [...context.xcomValues.entries()].filter(([key]) => key.startsWith(prefix)),
    templateVariables: Object.entries(context.templateVariables ?? {}),
    outletEventExtras: [...(context.outletEventExtras ?? new Map()).entries()],
    outletAliasEvents: [...(context.outletAliasEvents ?? new Map()).entries()]
      .map(([key, event]) => [key, serializeAssetEventInput(event)] as const),
    outletPartitionEvents: [...(context.outletPartitionEvents ?? new Map()).entries()]
      .map(([key, event]) => [key, serializeAssetEventInput(event)] as const),
  };
}

export function applyTaskWorkerContextChanges(
  context: TaskContextOptions,
  changes: TaskWorkerContextChanges,
): void {
  const taskXcomPrefix = taskWorkerXComPrefix(context);
  for (const [key, value] of changes.xcomEntries) {
    if (!key.startsWith(taskXcomPrefix)) {
      throw new Error('Task worker returned XCom data for another task instance.');
    }
    context.xcomValues.set(key, value);
  }
  if (context.templateVariables !== undefined) {
    for (const [key, value] of changes.templateVariables) {
      context.templateVariables[key] = value;
    }
  }
  for (const [uri, extra] of changes.outletEventExtras) {
    context.outletEventExtras?.set(uri, extra);
  }
  for (const [key, event] of changes.outletAliasEvents) {
    context.outletAliasEvents?.set(key, hydrateAssetEventInput(event));
  }
  for (const [key, event] of changes.outletPartitionEvents) {
    context.outletPartitionEvents?.set(key, hydrateAssetEventInput(event));
  }
}

function taskWorkerXComPrefix(context: TaskContextOptions): string {
  return `${context.taskId}\u0000${context.loop?.regionId ?? ''}\u0000${context.loop?.index ?? ''}\u0000${context.mapIndex}\u0000`;
}

function serializeAssetEventInput(event: AssetEventInput): SerializedAssetEventInput {
  return { ...event, asset: event.asset.toDefinition() };
}

function hydrateAssetEventInput(event: SerializedAssetEventInput): AssetEventInput {
  const asset = new Asset(event.asset.uri, {
    ...(event.asset.name === null ? {} : { name: event.asset.name }),
    extra: event.asset.extra,
    watchers: event.asset.watchers.map((watcher) => new AssetWatcher(watcher.name, watcher.trigger)),
    ...(event.asset.accessControl === undefined ? {} : { accessControl: event.asset.accessControl }),
  });
  return { ...event, asset };
}
