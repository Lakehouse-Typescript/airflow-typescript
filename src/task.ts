import type { TaskContext, TriggerRule, WeightRule } from './types.js';
import { hasDisallowedDoubleDots } from './dag-run-id.js';
import { normalizeTaskCallbacks } from './callbacks.js';
import type { TaskCallback, TaskCallbackInput } from './callbacks.js';
import { Asset, AssetAlias } from './assets.js';
import type { AssetReference } from './assets.js';
import { getTaskGroupScope } from './task-group-context.js';
import type { TaskGroupScope } from './task-group-context.js';
import {
  isTaskGroupDependency,
  TASK_DEPENDENCY_REFERENCE,
} from './task-group-types.js';
import type { TaskDependency, TaskDependencyInput, TaskDependencyReference } from './task-group-types.js';
import {
  getLabeledDependency,
  recordEdgeLabel,
  replaceLabeledNode,
  replaceUpstreamEdgeLabel,
} from './edge-labels.js';
import { getParamDefaults, normalizeParams } from './params.js';
import type { ParamsDefinition, ParamsInput } from './params.js';
import type { JsonValue } from './triggers.js';
import { normalizeTaskExtraLinkNames } from './task-extra-links.js';
import { renderTaskArguments } from './templates.js';
import { isRetryPolicy } from './retry-policy.js';
import type { RetryPolicy } from './retry-policy.js';
import { TaskMappingExpression } from './mapping-expression.js';
import type { MappingExpressionDefinition, MappingPlan, MappingSource, MappingTransform } from './mapping-expression.js';
import { MAPPED_GROUP_ARGUMENTS, resolveGroupInputs } from './mapped-group-input.js';
import {
  getDefaultTaskOwner,
  getDefaultTaskQueue,
  getDefaultTaskWeightRule,
  getDefaultTaskExecutionTimeoutMs,
  getDefaultTaskRetries,
  getDefaultTaskRetryDelayMs,
  getDefaultSensorTimeoutMs,
  getMaxMappedInstances,
} from './config.js';
import { TaskFailedError, TaskSkippedError } from './error-definitions.js';


export type TaskCallable<T = unknown> = (
  context: TaskContext,
  arguments_: Readonly<Record<string, unknown>>,
) => T | Promise<T>;

export type TemplateFilterFunction = (value: any, ...arguments_: any[]) => any;

export const MAX_MAP_LENGTH = 1024;

interface TaskMappingInputBase {
  readonly values?: readonly unknown[];
  readonly output?: TaskOutput<unknown>;
  readonly expression?: TaskMappingExpression;
}

export type TaskMappingInput =
  | (TaskMappingInputBase & { readonly kind: 'argument'; readonly parameter: string })
  | (TaskMappingInputBase & { readonly kind: 'kwargs' });

export type TaskMappingInputValue =
  | readonly unknown[]
  | Readonly<Record<string, unknown>>
  | TaskOutput<unknown>
  | TaskMappingExpression;

interface TaskMappingInputDefinitionBase {
  readonly values?: readonly unknown[];
  readonly sourceTaskId?: string;
  readonly sourceKey?: string;
  readonly expression?: MappingExpressionDefinition;
}

export type TaskMappingInputDefinition =
  | (TaskMappingInputDefinitionBase & {
      readonly kind: 'argument';
      readonly parameter: string;
    })
  | (TaskMappingInputDefinitionBase & { readonly kind: 'kwargs' });

/** @internal */
export const MAPPING_KWARGS_KEY = '__airflowMappingKwargs';

/** @internal */
export function mappingInputOutputs(input: TaskMappingInput): readonly TaskOutput<unknown>[] {
  return input.expression?.outputs() ?? (input.output === undefined ? [] : [input.output]);
}

interface TaskConstructionOptions {
  readonly callable?: TaskCallable<unknown>;
  readonly skipTemplateRendering?: boolean;
  readonly templateFields?: readonly string[];
  readonly providedOptions?: TaskOptions;
  readonly defaultsResolved?: boolean;
  readonly poolIsDefault?: boolean;
  readonly partialArguments?: Readonly<Record<string, unknown>>;
  readonly mappingInputs?: readonly TaskMappingInput[];
  readonly mappingInputDefinitions?: readonly TaskMappingInputDefinition[];
  readonly sensorOptions?: SensorDefinition | null;
  readonly externalClearMarkerDepth?: number | null;
  readonly controlFlow?: TaskControlFlow | null;
  readonly triggerRuleWasProvided?: boolean;
  readonly taskGroupPath?: string | null;
  readonly taskIdPrefix?: string | null;
  readonly taskGroupScope?: TaskGroupScope | null;
  readonly registerInTaskGroup?: boolean;
  readonly retryPolicyInBundle?: boolean;
  readonly templateMacrosInBundle?: boolean;
  readonly templateFiltersInBundle?: boolean;
}

declare const taskOutputValueType: unique symbol;

export class TaskOutput<T = unknown> {
  declare readonly [taskOutputValueType]?: T;
  readonly task: Task<unknown>;
  readonly key: string;

  constructor(task: Task<unknown>, key = 'return_value') {
    if (!(task instanceof Task)) {
      throw new TypeError('Task output references require a Task.');
    }
    if (typeof key !== 'string' || key.length === 0) {
      throw new TypeError('Task output keys must not be empty.');
    }
    this.task = task;
    this.key = key;
    Object.freeze(this);
  }

  map(transform: MappingTransform): TaskMappingExpression {
    return TaskMappingExpression.from(this).map(transform);
  }

  zip(...others: readonly MappingSource[]): TaskMappingExpression {
    return TaskMappingExpression.from(this).zip(...others);
  }

  zipLongest(fillValue: unknown, ...others: readonly MappingSource[]): TaskMappingExpression {
    return TaskMappingExpression.from(this).zipLongest(fillValue, ...others);
  }

  concat(...others: readonly MappingSource[]): TaskMappingExpression {
    return TaskMappingExpression.from(this).concat(...others);
  }
}

export interface TaskOptions {
  readonly startDate?: Date | null;
  readonly endDate?: Date | null;
  readonly taskDisplayName?: string | null;
  readonly operatorName?: string | null;
  readonly owner?: string;
  readonly templateFields?: readonly string[];
  readonly mapIndexTemplate?: string | null;
  readonly retries?: number;
  readonly retryDelayMs?: number;
  readonly retryExponentialBackoff?: number;
  readonly maxRetryDelayMs?: number | null;
  readonly onExecuteCallback?: TaskCallbackInput;
  readonly onSuccessCallback?: TaskCallbackInput;
  readonly onFailureCallback?: TaskCallbackInput;
  readonly onRetryCallback?: TaskCallbackInput;
  readonly onSkippedCallback?: TaskCallbackInput;
  readonly retryPolicy?: RetryPolicy | null;
  readonly executionTimeoutMs?: number | null;
  readonly triggerRule?: TriggerRule;
  readonly dependsOnPast?: boolean;
  readonly waitForDownstream?: boolean;
  readonly ignoreFirstDependsOnPast?: boolean;
  readonly setup?: boolean;
  readonly teardown?: boolean;
  readonly onFailureFailDagRun?: boolean;
  readonly returnsDagResult?: boolean;
  readonly doXcomPush?: boolean;
  readonly multipleOutputs?: boolean;
  readonly executor?: string | null;
  readonly queue?: string;
  readonly pool?: string | null;
  readonly poolSlots?: number;
  readonly maxActiveTisPerDag?: number | null;
  readonly maxActiveTisPerDagRun?: number | null;
  readonly priorityWeight?: number;
  readonly weightRule?: WeightRule;
  readonly inlets?: readonly AssetReference[];
  readonly outlets?: readonly AssetReference[];
  readonly extraLinks?: readonly string[];
  readonly params?: ParamsInput;
}

export type BranchTarget = string | readonly string[] | null;

export interface ShortCircuitOptions extends TaskOptions {
  readonly ignoreDownstreamTriggerRules?: boolean;
}

export type TaskControlFlow =
  | { readonly kind: 'branch' }
  | {
      readonly kind: 'condition';
      readonly whenTrueTaskId: string | null;
      readonly whenFalseTaskId: string | null;
    }
  | { readonly kind: 'switch'; readonly targetTaskIds: readonly string[] }
  | { readonly kind: 'shortCircuit'; readonly ignoreDownstreamTriggerRules: boolean };

export interface TaskTeardownOptions {
  readonly setups?: Task<unknown> | readonly Task<unknown>[];
  readonly onFailureFailDagRun?: boolean;
}

export type SensorMode = 'poke' | 'reschedule';

export interface SensorDefinition {
  readonly pokeIntervalMs: number;
  readonly timeoutMs: number;
  readonly mode: SensorMode;
  readonly softFail: boolean;
  readonly silentFail: boolean;
  readonly neverFail: boolean;
  readonly exponentialBackoff: boolean;
  readonly maxWaitMs: number | null;
}

export interface SensorOptions extends TaskOptions {
  readonly pokeIntervalMs?: number;
  readonly timeoutMs?: number;
  readonly mode?: SensorMode;
  readonly softFail?: boolean;
  readonly silentFail?: boolean;
  readonly neverFail?: boolean;
  readonly exponentialBackoff?: boolean;
  readonly maxWaitMs?: number | null;
}

export type SensorCallable<T = unknown> = (
  context: TaskContext,
  arguments_: Readonly<Record<string, unknown>>,
) => boolean | PokeReturnValue<T> | Promise<boolean | PokeReturnValue<T>>;

export class PokeReturnValue<T = unknown> {
  readonly isDone: boolean;
  readonly xcomValue: T | undefined;

  constructor(isDone: boolean, xcomValue?: T) {
    if (typeof isDone !== 'boolean') {
      throw new TypeError('PokeReturnValue isDone must be a boolean.');
    }
    this.isDone = isDone;
    this.xcomValue = xcomValue;
    Object.freeze(this);
  }
}

const taskIdPattern = /^[A-Za-z0-9_.-]+$/;

function normalizeTaskDate(value: Date | null | undefined, name: string): Date | null {
  if (value == null) return null;
  if (!(value instanceof Date) || Number.isNaN(value.getTime())) {
    throw new TypeError(`Task ${name} must be a valid Date or null.`);
  }
  return new Date(value);
}

export function validateIdentifier(kind: string, value: string): void {
  if (value.length === 0 || value.length > 250 || !taskIdPattern.test(value)) {
    throw new TypeError(`${kind} must be 1–250 characters using letters, numbers, '.', '_' or '-'.`);
  }
  if (kind === 'DAG ID' && hasDisallowedDoubleDots(value)) {
    throw new TypeError('DAG ID must not contain consecutive dots.');
  }
}

export class Task<T = unknown> implements TaskDependencyReference {
  readonly [TASK_DEPENDENCY_REFERENCE] = true as const;
  readonly taskId: string;
  #startDate: Date | null;
  #endDate: Date | null;
  readonly taskIdPrefix: string | null;
  readonly taskDisplayName: string;
  readonly operatorName: string | null;
  readonly owner: string;
  readonly groupPath: string | null;
  readonly retries: number;
  readonly retryDelayMs: number;
  readonly retryExponentialBackoff: number;
  readonly maxRetryDelayMs: number | null;
  readonly onExecuteCallbacks: readonly TaskCallback[];
  readonly onSuccessCallbacks: readonly TaskCallback[];
  readonly onFailureCallbacks: readonly TaskCallback[];
  readonly onRetryCallbacks: readonly TaskCallback[];
  readonly onSkippedCallbacks: readonly TaskCallback[];
  readonly retryPolicy: RetryPolicy | null;
  /** @internal */
  readonly retryPolicyInBundle: boolean;
  /** @internal */
  readonly templateMacrosInBundle: boolean;
  /** @internal */
  readonly templateFiltersInBundle: boolean;
  readonly executionTimeoutMs: number | null;
  readonly dependsOnPast: boolean;
  readonly waitForDownstream: boolean;
  readonly ignoreFirstDependsOnPast: boolean;
  readonly #teardownSetupTasks = new Set<Task<unknown>>();
  #triggerRule: TriggerRule;
  #triggerRuleWasProvided: boolean;
  #isSetup: boolean;
  #isTeardown: boolean;
  #onFailureFailDagRun: boolean;
  readonly returnsDagResult: boolean;
  readonly doXcomPush: boolean;
  readonly multipleOutputs: boolean;
  readonly executor: string | null;
  readonly queue: string;
  readonly pool: string;
  readonly poolIsDefault: boolean;
  readonly poolSlots: number;
  readonly maxActiveTisPerDag: number | null;
  readonly maxActiveTisPerDagRun: number | null;
  readonly priorityWeight: number;
  readonly weightRule: WeightRule;
  readonly inlets: readonly AssetReference[];
  readonly outlets: readonly AssetReference[];
  readonly extraLinks: readonly string[];
  readonly params: Readonly<Record<string, JsonValue>>;
  readonly paramDefinitions: ParamsDefinition;
  readonly templateFields: readonly string[];
  readonly mapIndexTemplate: string | null;
  readonly partialArguments: Readonly<Record<string, unknown>>;
  #mappingInputs: readonly TaskMappingInput[];
  #groupMapping: {
    readonly groupId: string; readonly task: Task<unknown>; readonly taskIds: readonly string[];
    readonly inputNames: readonly string[];
  } | null = null;
  #pendingMappingInputDefinitions: readonly TaskMappingInputDefinition[] | null;
  readonly sensorOptions: SensorDefinition | null;
  readonly externalClearMarkerDepth: number | null;
  #controlFlow: TaskControlFlow | null;
  readonly #providedOptions: TaskOptions;
  readonly #defaultsResolved: boolean;

  readonly #callable: TaskCallable<T>;
  readonly #skipTemplateRendering: boolean;
  readonly #upstream = new Set<Task<unknown>>();
  readonly #localTaskId: string;
  readonly #taskGroupScope: TaskGroupScope | null;
  #dagId: string | null = null;
  #dagParams: Readonly<Record<string, JsonValue>> = Object.freeze({});
  #dagTimezone = 'UTC';
  #renderTemplateAsNativeObj = false;
  #templateSearchPath: readonly string[] | null = null;
  #userDefinedMacros: Readonly<Record<string, unknown>> = Object.freeze({});
  #userDefinedFilters: Readonly<Record<string, TemplateFilterFunction>> = Object.freeze({});

  constructor(
    taskId: string,
    callable: TaskCallable<T>,
    options: TaskOptions = {},
    construction: TaskConstructionOptions = {},
  ) {
    if (typeof callable !== 'function') {
      throw new TypeError(`Task "${taskId}" requires a callable function.`);
    }
    this.#localTaskId = taskId;
    this.#taskGroupScope = construction.taskGroupScope === undefined
      ? getTaskGroupScope()
      : construction.taskGroupScope;
    this.groupPath = construction.taskGroupPath === undefined
      ? this.#taskGroupScope?.groupPath ?? null
      : construction.taskGroupPath;
    this.taskIdPrefix = construction.taskIdPrefix === undefined
      ? this.#taskGroupScope === null ? this.groupPath : this.#taskGroupScope.taskIdPrefix
      : construction.taskIdPrefix;
    this.taskId = this.taskIdPrefix === null ? taskId : `${this.taskIdPrefix}.${taskId}`;
    validateIdentifier('Task ID', this.taskId);
    this.#callable = callable;
    this.#skipTemplateRendering = construction.skipTemplateRendering ?? false;
    const resolvedOptions = { ...(this.#taskGroupScope?.taskDefaults ?? {}), ...options };
    this.#startDate = normalizeTaskDate(resolvedOptions.startDate, 'startDate');
    this.#endDate = normalizeTaskDate(resolvedOptions.endDate, 'endDate');
    this.#providedOptions = construction.providedOptions ?? Object.freeze({
      ...resolvedOptions,
      ...(resolvedOptions.startDate === undefined ? {} : { startDate: this.startDate }),
      ...(resolvedOptions.endDate === undefined ? {} : { endDate: this.endDate }),
    });
    this.#defaultsResolved = construction.defaultsResolved ?? false;
    this.taskDisplayName = normalizeTaskDisplayName(resolvedOptions.taskDisplayName, this.taskId);
    this.operatorName = normalizeTaskOperatorName(resolvedOptions.operatorName);
    this.owner = resolvedOptions.owner === undefined ? getDefaultTaskOwner() : resolvedOptions.owner;
    if (typeof this.owner !== 'string' || this.owner.trim().length === 0 || this.owner.length > 500) {
      throw new TypeError('Task owner must be a non-empty string of at most 500 characters.');
    }
    this.retries = resolvedOptions.retries ?? getDefaultTaskRetries();
    this.retryDelayMs = resolvedOptions.retryDelayMs ?? getDefaultTaskRetryDelayMs();
    this.retryExponentialBackoff = resolvedOptions.retryExponentialBackoff ?? 0;
    this.maxRetryDelayMs = resolvedOptions.maxRetryDelayMs ?? null;
    this.onExecuteCallbacks = normalizeTaskCallbacks(
      resolvedOptions.onExecuteCallback,
      `Task "${this.taskId}" onExecuteCallback`,
    );
    this.onSuccessCallbacks = normalizeTaskCallbacks(
      resolvedOptions.onSuccessCallback,
      `Task "${this.taskId}" onSuccessCallback`,
    );
    this.onFailureCallbacks = normalizeTaskCallbacks(
      resolvedOptions.onFailureCallback,
      `Task "${this.taskId}" onFailureCallback`,
    );
    this.onRetryCallbacks = normalizeTaskCallbacks(
      resolvedOptions.onRetryCallback,
      `Task "${this.taskId}" onRetryCallback`,
    );
    this.onSkippedCallbacks = normalizeTaskCallbacks(
      resolvedOptions.onSkippedCallback,
      `Task "${this.taskId}" onSkippedCallback`,
    );
    this.retryPolicy = resolvedOptions.retryPolicy ?? null;
    this.retryPolicyInBundle = construction.retryPolicyInBundle ?? false;
    this.templateMacrosInBundle = construction.templateMacrosInBundle ?? false;
    this.templateFiltersInBundle = construction.templateFiltersInBundle ?? false;
    this.executionTimeoutMs = resolvedOptions.executionTimeoutMs === undefined
      ? getDefaultTaskExecutionTimeoutMs()
      : resolvedOptions.executionTimeoutMs;
    for (const name of ['dependsOnPast', 'waitForDownstream', 'ignoreFirstDependsOnPast'] as const) {
      if (resolvedOptions[name] !== undefined && typeof resolvedOptions[name] !== 'boolean') {
        throw new TypeError(`Task ${name} must be a boolean.`);
      }
    }
    this.waitForDownstream = resolvedOptions.waitForDownstream ?? false;
    this.dependsOnPast = this.waitForDownstream || (resolvedOptions.dependsOnPast ?? false);
    this.ignoreFirstDependsOnPast = resolvedOptions.ignoreFirstDependsOnPast ?? false;
    this.#isSetup = resolvedOptions.setup ?? false;
    this.#isTeardown = resolvedOptions.teardown ?? false;
    if (
      resolvedOptions.onFailureFailDagRun !== undefined &&
      typeof resolvedOptions.onFailureFailDagRun !== 'boolean'
    ) {
      throw new TypeError('Task onFailureFailDagRun must be a boolean.');
    }
    this.#onFailureFailDagRun = resolvedOptions.onFailureFailDagRun ?? false;
    this.returnsDagResult = resolvedOptions.returnsDagResult ?? false;
    for (const name of ['doXcomPush', 'multipleOutputs'] as const) {
      if (resolvedOptions[name] !== undefined && typeof resolvedOptions[name] !== 'boolean') {
        throw new TypeError(`Task ${name} must be a boolean.`);
      }
    }
    this.doXcomPush = resolvedOptions.doXcomPush ?? true;
    this.multipleOutputs = resolvedOptions.multipleOutputs ?? false;
    this.#triggerRuleWasProvided = construction.triggerRuleWasProvided ?? resolvedOptions.triggerRule !== undefined;
    this.#triggerRule = resolvedOptions.triggerRule ?? (this.#isTeardown ? 'all_done_setup_success' : 'all_success');
    if (this.#isTeardown && this.#triggerRule !== 'all_done_setup_success') {
      throw new TypeError('Teardown tasks must use the all_done_setup_success trigger rule.');
    }
    this.executor = resolvedOptions.executor ?? null;
    this.queue = resolvedOptions.queue ?? getDefaultTaskQueue();
    this.pool = resolvedOptions.pool ?? 'default_pool';
    this.poolIsDefault = construction.poolIsDefault ?? (resolvedOptions.pool == null);
    this.poolSlots = resolvedOptions.poolSlots ?? 1;
    this.maxActiveTisPerDag = resolvedOptions.maxActiveTisPerDag ?? null;
    this.maxActiveTisPerDagRun = resolvedOptions.maxActiveTisPerDagRun ?? null;
    this.priorityWeight = resolvedOptions.priorityWeight ?? 1;
    this.weightRule = resolvedOptions.weightRule ?? getDefaultTaskWeightRule();
    this.inlets = normalizeTaskAssets(resolvedOptions.inlets ?? [], 'Task inlets');
    this.outlets = normalizeTaskAssets(resolvedOptions.outlets ?? [], 'Task outlets');
    this.extraLinks = normalizeTaskExtraLinkNames(resolvedOptions.extraLinks ?? []);
    this.paramDefinitions = normalizeParams(resolvedOptions.params, `Task "${this.taskId}" params`);
    this.params = getParamDefaults(this.paramDefinitions);
    this.templateFields = normalizeTemplateFields(resolvedOptions.templateFields);
    this.mapIndexTemplate = normalizeMapIndexTemplate(resolvedOptions.mapIndexTemplate);
    this.partialArguments = cloneTaskArguments(construction.partialArguments ?? {}, 'partial arguments');
    this.#mappingInputs = Object.freeze([...(construction.mappingInputs ?? [])]);
    this.#pendingMappingInputDefinitions = construction.mappingInputDefinitions === undefined
      ? null
      : Object.freeze([...construction.mappingInputDefinitions]);
    this.sensorOptions = construction.sensorOptions === undefined || construction.sensorOptions === null
      ? null
      : normalizeSensorDefinition(construction.sensorOptions);
    this.externalClearMarkerDepth = construction.externalClearMarkerDepth ?? null;
    if (this.externalClearMarkerDepth !== null &&
        (!Number.isSafeInteger(this.externalClearMarkerDepth) || this.externalClearMarkerDepth < 1)) {
      throw new RangeError('External clear recursion depth must be a positive safe integer.');
    }
    this.#controlFlow = normalizeTaskControlFlow(construction.controlFlow);

    if (!Number.isSafeInteger(this.retries) || this.retries < 0) {
      throw new RangeError('Task retries must be a non-negative safe integer.');
    }
    if (!Number.isSafeInteger(this.retryDelayMs) || this.retryDelayMs < 0) {
      throw new RangeError('Task retryDelayMs must be a non-negative safe integer.');
    }
    if (typeof this.retryExponentialBackoff !== 'number' ||
        !Number.isFinite(this.retryExponentialBackoff) || this.retryExponentialBackoff < 0) {
      throw new RangeError('Task retryExponentialBackoff must be a non-negative finite number.');
    }
    if (this.maxRetryDelayMs !== null &&
        (!Number.isSafeInteger(this.maxRetryDelayMs) || this.maxRetryDelayMs < 0)) {
      throw new RangeError('Task maxRetryDelayMs must be a non-negative safe integer or null.');
    }
    if (this.retryPolicy !== null && !isRetryPolicy(this.retryPolicy)) {
      throw new TypeError('Task retryPolicy must implement evaluate() or be null.');
    }
    if (
      typeof this.retryPolicyInBundle !== 'boolean' ||
      typeof this.templateMacrosInBundle !== 'boolean' ||
      typeof this.templateFiltersInBundle !== 'boolean'
    ) {
      throw new TypeError('Task bundle-backed runtime capability flags must be booleans.');
    }
    if (this.executionTimeoutMs !== null &&
        (!Number.isSafeInteger(this.executionTimeoutMs) || this.executionTimeoutMs < 0)) {
      throw new RangeError('Task executionTimeoutMs must be a non-negative safe integer or null.');
    }
    if (
      typeof this.#isSetup !== 'boolean' || typeof this.#isTeardown !== 'boolean' ||
      typeof this.#onFailureFailDagRun !== 'boolean' ||
      typeof this.returnsDagResult !== 'boolean'
    ) {
      throw new TypeError('Task setup, teardown, onFailureFailDagRun, and returnsDagResult options must be booleans.');
    }
    if (this.#isSetup && this.#isTeardown) {
      throw new TypeError(`Task "${this.taskId}" cannot be both a setup and a teardown.`);
    }
    if (this.executor !== null &&
        (typeof this.executor !== 'string' || this.executor.trim().length === 0 || this.executor.length > 250)) {
      throw new TypeError('Task executor must be null or a non-empty name of at most 250 characters.');
    }
    if (typeof this.queue !== 'string' || this.queue.trim().length === 0 || this.queue.length > 250) {
      throw new TypeError('Task queue must be 1–250 characters.');
    }
    if (typeof this.pool !== 'string' || this.pool.trim().length === 0 || this.pool.length > 256) {
      throw new TypeError('Task pool must be 1–256 characters.');
    }
    if (!Number.isSafeInteger(this.poolSlots) || this.poolSlots < 1) {
      throw new RangeError('Task poolSlots must be a positive safe integer.');
    }
    for (const [name, limit] of [
      ['maxActiveTisPerDag', this.maxActiveTisPerDag],
      ['maxActiveTisPerDagRun', this.maxActiveTisPerDagRun],
    ] as const) {
      if (limit !== null && (!Number.isSafeInteger(limit) || limit < 1)) {
        throw new RangeError(`Task ${name} must be a positive safe integer or null.`);
      }
    }
    if (!Number.isInteger(this.priorityWeight) || this.priorityWeight < -2_147_483_648 || this.priorityWeight > 2_147_483_647) {
      throw new RangeError('Task priorityWeight must fit in a signed 32-bit integer.');
    }
    if (!isWeightRule(this.weightRule)) {
      throw new TypeError(`Unsupported task weight rule: ${String(this.weightRule)}`);
    }
    if (!isTriggerRule(this.triggerRule)) {
      throw new TypeError(`Unsupported trigger rule: ${String(this.triggerRule)}`);
    }
    for (const input of this.mappingInputs) {
      for (const output of mappingInputOutputs(input)) this.#upstream.add(output.task);
    }

    if (construction.registerInTaskGroup !== false) {
      this.#taskGroupScope?.registerTask(this as Task<unknown>);
    }
  }

  get output(): TaskOutput<T> {
    return new TaskOutput(this);
  }

  get startDate(): Date | null {
    return this.#startDate === null ? null : new Date(this.#startDate);
  }

  get endDate(): Date | null {
    return this.#endDate === null ? null : new Date(this.#endDate);
  }

  /** @internal */
  applyDagDateBounds(startDate: Date | null, endDate: Date | null): void {
    this.assertAvailableForDag();
    if (startDate !== null && (this.#startDate === null || this.#startDate < startDate)) {
      this.#startDate = new Date(startDate);
    }
    if (endDate !== null && (this.#endDate === null || this.#endDate > endDate)) {
      this.#endDate = new Date(endDate);
    }
  }

  /** @internal */
  applyDagDefaults(defaults: TaskOptions): void {
    if (this.#defaultsResolved) return;
    this.assertAvailableForDag();
    const resolved = new Task<T>(this.#localTaskId, this.#callable, {
      ...defaults,
      ...this.#providedOptions,
      ...(this.isSetup ? { setup: true } : {}),
      ...(this.isTeardown ? { teardown: true, triggerRule: 'all_done_setup_success' } : {}),
      ...(this.onFailureFailDagRun ? { onFailureFailDagRun: true } : {}),
    }, {
      partialArguments: this.partialArguments,
      mappingInputs: this.mappingInputs,
      sensorOptions: this.sensorOptions,
      externalClearMarkerDepth: this.externalClearMarkerDepth,
      controlFlow: this.controlFlow,
      taskGroupPath: this.groupPath,
      taskGroupScope: this.#taskGroupScope,
      taskIdPrefix: this.taskIdPrefix,
      registerInTaskGroup: false,
      retryPolicyInBundle: this.retryPolicyInBundle,
      templateMacrosInBundle: this.templateMacrosInBundle,
      templateFiltersInBundle: this.templateFiltersInBundle,
    });
    if (resolved.triggerRule === 'always' && this.mappingInputs.some((input) => mappingInputOutputs(input).length > 0)) {
      throw new TypeError('Task-generated mapping cannot use the always trigger rule.');
    }
    Object.assign(this, resolved);
    this.#startDate = resolved.#startDate;
    this.#endDate = resolved.#endDate;
    this.#triggerRule = resolved.#triggerRule;
    this.#triggerRuleWasProvided = resolved.#triggerRuleWasProvided;
    this.#isSetup = resolved.#isSetup;
    this.#isTeardown = resolved.#isTeardown;
    this.#onFailureFailDagRun = resolved.#onFailureFailDagRun;
  }

  get triggerRule(): TriggerRule {
    return this.#triggerRule;
  }

  get isSetup(): boolean {
    return this.#isSetup;
  }

  get controlFlow(): TaskControlFlow | null {
    return this.#controlFlow;
  }

  get isTeardown(): boolean {
    return this.#isTeardown;
  }

  get onFailureFailDagRun(): boolean {
    return this.#onFailureFailDagRun;
  }

  get teardownSetupTasks(): readonly Task<unknown>[] {
    return Object.freeze([
      ...new Set([
        ...this.#teardownSetupTasks,
        ...[...this.#upstream].filter((task) => task.isSetup),
      ]),
    ]);
  }

  #assertCanBeSetup(): void {
    this.assertAvailableForDag();
    if (this.#isTeardown) {
      throw new TypeError(`Task "${this.taskId}" cannot be both a setup and a teardown.`);
    }
  }

  asSetup(): this {
    this.#assertCanBeSetup();
    this.#isSetup = true;
    return this;
  }

  asTeardown(options: TaskTeardownOptions = {}): this {
    this.assertAvailableForDag();
    if (this.#isSetup) {
      throw new TypeError(`Task "${this.taskId}" cannot be both a setup and a teardown.`);
    }
    if (options.onFailureFailDagRun !== undefined && typeof options.onFailureFailDagRun !== 'boolean') {
      throw new TypeError('Teardown onFailureFailDagRun must be a boolean.');
    }
    if (this.#triggerRuleWasProvided && this.#triggerRule !== 'all_done_setup_success') {
      throw new TypeError('Teardown tasks must use the all_done_setup_success trigger rule.');
    }
    let setups: readonly Task<unknown>[] = [];
    if (options.setups !== undefined) {
      setups = Array.isArray(options.setups)
        ? options.setups as readonly Task<unknown>[]
        : [options.setups as Task<unknown>];
      if (setups.length === 0) {
        throw new TypeError('Teardown setups must contain at least one setup task.');
      }
      for (const setup of setups) {
        if (!(setup instanceof Task)) {
          throw new TypeError('Teardown setups must be Task instances.');
        }
        if (setup === this) {
          throw new TypeError(`Task "${this.taskId}" cannot be its own setup.`);
        }
        setup.#assertCanBeSetup();
      }
    }

    this.#isTeardown = true;
    this.#triggerRule = 'all_done_setup_success';
    if (options.onFailureFailDagRun !== undefined) {
      this.#onFailureFailDagRun = options.onFailureFailDagRun;
    }
    for (const setup of setups) {
      setup.asSetup();
      this.#teardownSetupTasks.add(setup);
      this.#upstream.add(setup);
    }
    return this;
  }

  outputFor(key: string): TaskOutput<unknown> {
    return new TaskOutput(this, key);
  }

  partial(arguments_: Readonly<Record<string, unknown>>): Task<T> {
    this.assertAvailableForDag();
    if (this.mappingInputs.length > 0) {
      throw new Error(`Task "${this.taskId}" already has mapped arguments.`);
    }
    const additions = cloneTaskArguments(arguments_, 'partial arguments');
    for (const key of Object.keys(additions)) {
      validateMappingParameterName(key);
      if (Object.hasOwn(this.partialArguments, key)) {
        throw new TypeError(`Task argument "${key}" is already partial.`);
      }
    }
    const partialArguments = cloneTaskArguments(
      { ...this.partialArguments, ...additions },
      'partial arguments',
    );
    return this.#clone({ partialArguments });
  }

  expand(arguments_: Readonly<Record<string, TaskMappingInputValue>>): Task<T> {
    this.assertAvailableForDag();
    if (this.#groupMapping !== null) throw new Error(`Task "${this.taskId}" is inside a mapped task group.`);
    if (this.mappingInputs.length > 0) {
      throw new Error(`Task "${this.taskId}" already has mapped arguments.`);
    }
    if (typeof arguments_ !== 'object' || arguments_ === null || Array.isArray(arguments_)) {
      throw new TypeError('Task expand arguments must be an object.');
    }
    const names = Object.keys(arguments_);
    if (names.length === 0) {
      throw new TypeError('Task expand requires at least one mapped argument.');
    }
    if (
      this.triggerRule === 'always' &&
      names.some((parameter) => {
        const value = arguments_[parameter];
        return value instanceof TaskOutput || (value instanceof TaskMappingExpression && value.outputs().length > 0);
      })
    ) {
      throw new TypeError('Task-generated mapping cannot use the always trigger rule.');
    }
    const partialKeys = new Set(Object.keys(this.partialArguments));
    const mappingInputs = names.map((parameter): TaskMappingInput => {
      validateMappingParameterName(parameter);
      if (partialKeys.has(parameter)) {
        throw new TypeError(`Task argument "${parameter}" cannot be both partial and mapped.`);
      }
      const value = arguments_[parameter];
      if (value instanceof TaskMappingExpression) {
        if (value.outputs().some((output) => output.task.taskId === this.taskId)) {
          throw new TypeError(`Task "${this.taskId}" cannot map over its own output.`);
        }
        return Object.freeze({ kind: 'argument', parameter, expression: value });
      }
      if (value instanceof TaskOutput) {
        if (value.task.taskId === this.taskId) {
          throw new TypeError(`Task "${this.taskId}" cannot map over its own output.`);
        }
        return Object.freeze({ kind: 'argument', parameter, output: value });
      }
      if (!Array.isArray(value) && !isPlainRecord(value)) {
        throw new TypeError(`Mapped argument "${parameter}" must be an array, object, or Task output.`);
      }
      const mappingValues = Array.isArray(value) ? value : Object.entries(value);
      const limit = getMaxMappedInstances();
      if (mappingValues.length > limit) {
        throw new RangeError(`Mapped argument "${parameter}" exceeds the maximum length of ${limit}.`);
      }
      return Object.freeze({
        kind: 'argument',
        parameter,
        values: cloneTaskArguments({ values: mappingValues }, `mapped argument "${parameter}"`).values as readonly unknown[],
      });
    });
    return this.#clone({ mappingInputs });
  }

  expandKwargs(values: readonly Readonly<Record<string, unknown>>[] | TaskOutput<unknown> | TaskMappingExpression): Task<T> {
    this.assertAvailableForDag();
    if (this.#groupMapping !== null) throw new Error(`Task "${this.taskId}" is inside a mapped task group.`);
    if (this.mappingInputs.length > 0) {
      throw new Error(`Task "${this.taskId}" already has mapped arguments.`);
    }
    if (values instanceof TaskMappingExpression) {
      if (this.triggerRule === 'always' && values.outputs().length > 0) {
        throw new TypeError('Task-generated mapping cannot use the always trigger rule.');
      }
      if (values.outputs().some((output) => output.task.taskId === this.taskId)) {
        throw new TypeError(`Task "${this.taskId}" cannot map over its own output.`);
      }
      return this.#clone({ mappingInputs: [Object.freeze({ kind: 'kwargs', expression: values })] });
    }
    if (values instanceof TaskOutput) {
      if (this.triggerRule === 'always') {
        throw new TypeError('Task-generated mapping cannot use the always trigger rule.');
      }
      if (values.task.taskId === this.taskId) {
        throw new TypeError(`Task "${this.taskId}" cannot map over its own output.`);
      }
      return this.#clone({ mappingInputs: [Object.freeze({ kind: 'kwargs', output: values })] });
    }
    if (!Array.isArray(values)) {
      throw new TypeError('Task expandKwargs requires an array of argument objects or a Task output.');
    }
    const limit = getMaxMappedInstances();
    if (values.length > limit) {
      throw new RangeError(`Mapped arguments exceed the maximum length of ${limit}.`);
    }
    const clonedValues = cloneTaskArguments({ values }, 'mapped keyword arguments').values as readonly unknown[];
    const partialKeys = new Set(Object.keys(this.partialArguments));
    for (const value of clonedValues) {
      if (!isPlainRecord(value)) {
        throw new TypeError('Each expandKwargs value must be a plain object.');
      }
      for (const parameter of Object.keys(value)) {
        validateMappingParameterName(parameter);
        if (partialKeys.has(parameter)) {
          throw new TypeError(`Task argument "${parameter}" cannot be both partial and mapped.`);
        }
      }
    }
    return this.#clone({
      mappingInputs: [
        Object.freeze({
          kind: 'kwargs',
          values: clonedValues as readonly Readonly<Record<string, unknown>>[],
        }),
      ],
    });
  }

  get upstreamTasks(): readonly Task<unknown>[] {
    return [...this.#upstream];
  }

  get mappingInputs(): readonly TaskMappingInput[] {
    return this.#mappingInputs;
  }

  /** @internal */
  get groupMapping(): {
    readonly groupId: string; readonly task: Task<unknown>; readonly taskIds: readonly string[];
    readonly inputNames: readonly string[];
  } | null {
    return this.#groupMapping;
  }

  /** @internal */
  setGroupMapping(groupId: string, task: Task<unknown>, taskIds: readonly string[], inputNames: readonly string[]): void {
    this.assertAvailableForDag();
    if (this.#groupMapping !== null || this.mappingInputs.length > 0) {
      throw new Error(`Task "${this.taskId}" cannot be mapped inside a mapped task group.`);
    }
    this.#groupMapping = Object.freeze({ groupId, task, taskIds, inputNames });
    for (const input of task.mappingInputs) {
      for (const output of mappingInputOutputs(input)) this.#upstream.add(output.task);
    }
  }

  /** @internal */
  resolveSerializedMappingInputs(tasksById: ReadonlyMap<string, Task<unknown>>): void {
    const definitions = this.#pendingMappingInputDefinitions;
    if (definitions === null) {
      return;
    }
    if (this.#mappingInputs.length > 0) {
      throw new Error('Task "' + this.taskId + '" cannot combine runtime and serialized mapping inputs.');
    }
    this.#pendingMappingInputDefinitions = null;
    this.#mappingInputs = Object.freeze(definitions.map((definition): TaskMappingInput => {
      if (definition.expression !== undefined) {
        const expression = TaskMappingExpression.fromDefinition(definition.expression, tasksById);
        return definition.kind === 'kwargs'
          ? Object.freeze({ kind: 'kwargs', expression })
          : Object.freeze({ kind: 'argument', parameter: definition.parameter, expression });
      }
      if (definition.sourceTaskId !== undefined) {
        const sourceTask = tasksById.get(definition.sourceTaskId);
        if (sourceTask === undefined) {
          throw new Error(
            'Task "' + this.taskId + '" maps from missing task "' + definition.sourceTaskId + '".',
          );
        }
        const output = new TaskOutput(sourceTask, definition.sourceKey ?? 'return_value');
        return definition.kind === 'kwargs'
          ? Object.freeze({ kind: 'kwargs', output })
          : Object.freeze({ kind: 'argument', parameter: definition.parameter, output });
      }
      const values = definition.values ?? [];
      if (definition.kind === 'kwargs') {
        if (values.some((value) => !isPlainRecord(value))) {
          throw new TypeError('Task "' + this.taskId + '" serialized keyword mappings must contain objects.');
        }
        return Object.freeze({
          kind: 'kwargs',
          values: values as readonly Readonly<Record<string, unknown>>[],
        });
      }
      return Object.freeze({
        kind: 'argument',
        parameter: definition.parameter,
        values,
      });
    }));
    for (const input of this.#mappingInputs) {
      for (const output of mappingInputOutputs(input)) this.#upstream.add(output.task);
    }
  }

  /** @internal */
  replaceUpstreamTask(previous: Task<unknown>, next: Task<unknown>): void {
    if (this.#dagId !== null) {
      throw new Error(`Task "${this.taskId}" is already part of DAG "${this.#dagId}".`);
    }
    if (this.#upstream.delete(previous)) {
      // Keep the setup association when a loop gate replaces the dependency.
      if (this.#isTeardown && previous.isSetup) this.#teardownSetupTasks.add(previous);
      replaceUpstreamEdgeLabel(previous, this, next);
      this.#upstream.add(next);
    }
  }

  dependsOn(...dependencies: readonly TaskDependencyInput[]): this {
    if (this.#dagId !== null) {
      throw new Error(`Task "${this.taskId}" is already part of DAG "${this.#dagId}".`);
    }

    for (const dependencyInput of dependencies) {
      const labeled = getLabeledDependency(dependencyInput);
      const dependencyNodes = labeled?.nodes ?? [dependencyInput as TaskDependency];
      for (const dependency of dependencyNodes) {
        let upstreamTasks: readonly Task<unknown>[];
        if (dependency instanceof Task) {
          dependency.assertAvailableForDag();
          upstreamTasks = [dependency];
        } else if (isTaskGroupDependency(dependency)) {
          dependency.assertAvailableForDag();
          if (dependency.tasks.includes(this as Task<unknown>)) {
            throw new Error(`Task "${this.taskId}" cannot depend on a TaskGroup that contains it.`);
          }
          upstreamTasks = dependency.leafTasks;
        } else {
          throw new TypeError('Task dependencies must be tasks or TaskGroups.');
        }

        for (const task of upstreamTasks) {
          if (task === this) {
            throw new Error(`Task "${this.taskId}" cannot depend on itself.`);
          }
          this.#upstream.add(task);
        }
        if (labeled !== undefined) {
          recordEdgeLabel(dependency, this, labeled.label);
        }
      }
    }

    return this;
  }

  /** @internal */
  configureControlFlow(controlFlow: TaskControlFlow): void {
    this.assertAvailableForDag();
    this.#controlFlow = normalizeTaskControlFlow(controlFlow);
  }

  before(...downstream: readonly TaskDependencyInput[]): this {
    this.assertAvailableForDag();
    for (const dependencyInput of downstream) {
      const labeled = getLabeledDependency(dependencyInput);
      const downstreamNodes = labeled?.nodes ?? [dependencyInput as TaskDependency];
      for (const node of downstreamNodes) {
        node.dependsOn(this);
        if (labeled !== undefined) {
          recordEdgeLabel(this, node, labeled.label);
        }
      }
    }
    return this;
  }

  after(...upstream: readonly TaskDependencyInput[]): this {
    this.dependsOn(...upstream);
    return this;
  }

  /** @internal */
  assertAvailableForDag(): void {
    if (this.#dagId !== null) {
      throw new Error(`Task "${this.taskId}" is already part of DAG "${this.#dagId}".`);
    }
  }

  /** @internal */
  invoke(context: TaskContext): T | Promise<T> {
    return this.invokeWithArguments(context, this.partialArguments);
  }

  /** @internal */
  invokeWithArguments(context: TaskContext, arguments_: Readonly<Record<string, unknown>>): T | Promise<T> {
    if (this.#groupMapping !== null) {
      return this.resolveGroupArguments(arguments_).then((resolved) => this.invokeResolved(context, resolved));
    }
    if (this.mappingInputs.some((input) => input.expression !== undefined)) {
      return this.resolveMappingArguments(arguments_).then((resolved) => this.invokeResolved(context, resolved));
    }
    return this.invokeResolved(context, arguments_);
  }

  /** @internal */
  withArgumentResolver(
    resolveArguments: (context: TaskContext, task: Task<unknown>) => Promise<Readonly<Record<string, unknown>>>,
    arguments_: Readonly<Record<string, unknown>>,
    templateFields: readonly string[],
  ): Task<T> {
    this.assertAvailableForDag();
    if (this.mappingInputs.length > 0 || this.#groupMapping !== null) {
      throw new TypeError('A task with mapped arguments cannot use an argument resolver.');
    }
    const defaults = this.partialArguments;
    let task: Task<T>;
    task = this.#clone({
      callable: async (context) => this.#callable(context, { ...defaults, ...await resolveArguments(context, task) }),
      partialArguments: { ...defaults, ...arguments_ },
      skipTemplateRendering: true,
      templateFields,
      providedOptions: { ...this.#providedOptions, templateFields },
    });
    return task;
  }

  /** @internal */
  async resolveGroupArguments(arguments_: Readonly<Record<string, unknown>>): Promise<Readonly<Record<string, unknown>>> {
    if (this.#groupMapping === null) return arguments_;
    const groupArguments = arguments_[MAPPED_GROUP_ARGUMENTS];
    if (typeof groupArguments !== 'object' || groupArguments === null || Array.isArray(groupArguments)) {
      throw new TypeError('Mapped task group arguments are missing.');
    }
    const inputs = await this.#groupMapping.task.resolveMappingArguments(groupArguments as Record<string, unknown>);
    if (this.#groupMapping.inputNames.some((name) => !Object.hasOwn(inputs, name)) ||
        Object.keys(inputs).some((name) => !this.#groupMapping!.inputNames.includes(name))) {
      throw new TypeError(`Mapped TaskGroup "${this.#groupMapping.groupId}" received unexpected or missing inputs.`);
    }
    const { [MAPPED_GROUP_ARGUMENTS]: _groupArguments, ...rest } = arguments_;
    return resolveGroupInputs(rest, this.#groupMapping.groupId, inputs) as Readonly<Record<string, unknown>>;
  }

  /** @internal */
  async resolveMappingArguments(arguments_: Readonly<Record<string, unknown>>): Promise<Readonly<Record<string, unknown>>> {
    const resolved = { ...arguments_ };
    for (const input of this.mappingInputs) {
      if (input.expression === undefined) continue;
      if (input.kind === 'argument') {
        resolved[input.parameter] = await input.expression.evaluate(resolved[input.parameter] as MappingPlan);
      } else {
        const value = await input.expression.evaluate(resolved[MAPPING_KWARGS_KEY] as MappingPlan);
        delete resolved[MAPPING_KWARGS_KEY];
        if (!isPlainRecord(value)) throw new TypeError('Each expandKwargs value must be a plain object.');
        for (const parameter of Object.keys(value)) {
          validateMappingParameterName(parameter);
          if (Object.hasOwn(resolved, parameter)) {
            throw new TypeError(`Task argument "${parameter}" cannot be both partial and mapped.`);
          }
        }
        Object.assign(resolved, value);
      }
    }
    return resolved;
  }

  private invokeResolved(context: TaskContext, arguments_: Readonly<Record<string, unknown>>): T | Promise<T> {
    if (this.#skipTemplateRendering || this.templateFields.length === 0) {
      return this.#callable(context, arguments_);
    }
    return renderTaskArguments(this, context, arguments_)
      .then((renderedArguments) => this.#callable(context, renderedArguments));
  }

  /** @internal */
  getMappingInputDefinitions(): readonly TaskMappingInputDefinition[] {
    return Object.freeze(
      this.mappingInputs.map((input): TaskMappingInputDefinition => {
        if (input.expression !== undefined) {
          return input.kind === 'kwargs'
            ? Object.freeze({ kind: 'kwargs', expression: input.expression.definition() })
            : Object.freeze({ kind: 'argument', parameter: input.parameter, expression: input.expression.definition() });
        }
        if (input.kind === 'kwargs') {
          return input.output === undefined
            ? Object.freeze({ kind: 'kwargs', values: input.values ?? [] })
            : Object.freeze({
                kind: 'kwargs',
                sourceTaskId: input.output.task.taskId,
                sourceKey: input.output.key,
              });
        }
        return input.output === undefined
          ? Object.freeze({ kind: 'argument', parameter: input.parameter, values: input.values ?? [] })
          : Object.freeze({
              kind: 'argument',
              parameter: input.parameter,
              sourceTaskId: input.output.task.taskId,
              sourceKey: input.output.key,
            });
      }),
    );
  }

  /** @internal */
  seal(
    dagId: string,
    templateSettings: {
      readonly renderTemplateAsNativeObj: boolean;
      readonly templateSearchPath: readonly string[] | null;
      readonly timezone: string;
      readonly dagParams: Readonly<Record<string, JsonValue>>;
      readonly userDefinedMacros: Readonly<Record<string, unknown>>;
      readonly userDefinedFilters: Readonly<Record<string, TemplateFilterFunction>>;
    },
  ): void {
    this.assertAvailableForDag();
    this.#dagId = dagId;
    this.#dagParams = templateSettings.dagParams;
    this.#dagTimezone = templateSettings.timezone;
    this.#renderTemplateAsNativeObj = templateSettings.renderTemplateAsNativeObj;
    this.#templateSearchPath = templateSettings.templateSearchPath;
    this.#userDefinedMacros = templateSettings.userDefinedMacros;
    this.#userDefinedFilters = templateSettings.userDefinedFilters;
  }

  /** @internal */
  get renderTemplateAsNativeObj(): boolean {
    return this.#renderTemplateAsNativeObj;
  }

  /** @internal */
  get dagTimezone(): string {
    return this.#dagTimezone;
  }

  /** @internal */
  get dagParams(): Readonly<Record<string, JsonValue>> {
    return this.#dagParams;
  }

  /** @internal */
  get templateSearchPath(): readonly string[] | null {
    return this.#templateSearchPath;
  }

  /** @internal */
  get userDefinedMacros(): Readonly<Record<string, unknown>> {
    return this.#userDefinedMacros;
  }

  /** @internal */
  get userDefinedFilters(): Readonly<Record<string, TemplateFilterFunction>> {
    return this.#userDefinedFilters;
  }

  #clone(construction: TaskConstructionOptions): Task<T> {
    const clone = new Task<T>(
      this.#localTaskId,
      (construction.callable ?? this.#callable) as TaskCallable<T>,
      {
        startDate: this.startDate,
        endDate: this.endDate,
        taskDisplayName: this.taskDisplayName,
        operatorName: this.operatorName,
        owner: this.owner,
        retries: this.retries,
        retryDelayMs: this.retryDelayMs,
        retryExponentialBackoff: this.retryExponentialBackoff,
        maxRetryDelayMs: this.maxRetryDelayMs,
        onExecuteCallback: this.onExecuteCallbacks,
        onSuccessCallback: this.onSuccessCallbacks,
        onFailureCallback: this.onFailureCallbacks,
        onRetryCallback: this.onRetryCallbacks,
        onSkippedCallback: this.onSkippedCallbacks,
        retryPolicy: this.retryPolicy,
        executionTimeoutMs: this.executionTimeoutMs,
        triggerRule: this.triggerRule,
        dependsOnPast: this.dependsOnPast,
        waitForDownstream: this.waitForDownstream,
        ignoreFirstDependsOnPast: this.ignoreFirstDependsOnPast,
        setup: this.isSetup,
        teardown: this.isTeardown,
        onFailureFailDagRun: this.onFailureFailDagRun,
        returnsDagResult: this.returnsDagResult,
        doXcomPush: this.doXcomPush,
        multipleOutputs: this.multipleOutputs,
        executor: this.executor,
        queue: this.queue,
        pool: this.pool,
        poolSlots: this.poolSlots,
        maxActiveTisPerDag: this.maxActiveTisPerDag,
        maxActiveTisPerDagRun: this.maxActiveTisPerDagRun,
        priorityWeight: this.priorityWeight,
        weightRule: this.weightRule,
        inlets: this.inlets,
        outlets: this.outlets,
        extraLinks: this.extraLinks,
        params: this.paramDefinitions,
        templateFields: construction.templateFields ?? this.templateFields,
        mapIndexTemplate: this.mapIndexTemplate,
      },
      {
        partialArguments: construction.partialArguments ?? this.partialArguments,
        skipTemplateRendering: construction.skipTemplateRendering ?? this.#skipTemplateRendering,
        mappingInputs: construction.mappingInputs ?? this.mappingInputs,
        sensorOptions: this.sensorOptions,
        externalClearMarkerDepth: this.externalClearMarkerDepth,
        controlFlow: this.controlFlow,
        triggerRuleWasProvided: this.#triggerRuleWasProvided,
        taskGroupPath: this.groupPath,
        taskGroupScope: this.#taskGroupScope,
        registerInTaskGroup: false,
        taskIdPrefix: this.taskIdPrefix,
        retryPolicyInBundle: this.retryPolicyInBundle,
        templateMacrosInBundle: this.templateMacrosInBundle,
        templateFiltersInBundle: this.templateFiltersInBundle,
        providedOptions: construction.providedOptions ?? this.#providedOptions,
        defaultsResolved: this.#defaultsResolved,
        poolIsDefault: this.poolIsDefault,
      },
    );
    for (const upstream of this.#upstream) {
      clone.#upstream.add(upstream);
    }
    clone.#groupMapping = this.#groupMapping;
    replaceLabeledNode(this, clone);
    for (const setup of this.#teardownSetupTasks) {
      clone.#teardownSetupTasks.add(setup);
    }
    this.#taskGroupScope?.replaceTask(this as Task<unknown>, clone as Task<unknown>);
    return clone;
  }
}

function normalizeTaskAssets(value: readonly AssetReference[], name: string): readonly AssetReference[] {
  if (!Array.isArray(value)) {
    throw new TypeError(`${name} must be an array of Asset or AssetAlias instances.`);
  }
  const assets = new Map<string, AssetReference>();
  for (const item of value) {
    if (!(item instanceof Asset) && !(item instanceof AssetAlias)) {
      throw new TypeError(`${name} must contain only Asset or AssetAlias instances.`);
    }
    const key = item instanceof Asset ? `asset:${item.uri}` : `alias:${item.name}`;
    if (!assets.has(key)) {
      assets.set(key, item);
    }
  }
  return Object.freeze([...assets.values()]);
}

function cloneTaskArguments<T extends Readonly<Record<string, unknown>>>(
  value: T,
  name: string,
): Readonly<Record<string, unknown>> {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) {
    throw new TypeError(`${name} must be an object.`);
  }
  const prototype = Object.getPrototypeOf(value);
  if (prototype !== Object.prototype && prototype !== null) {
    throw new TypeError(`${name} must be a plain object.`);
  }
  try {
    const serialized = JSON.stringify(value, (_key, item: unknown) => {
      if (
        item === undefined ||
        typeof item === 'function' ||
        typeof item === 'symbol' ||
        typeof item === 'bigint' ||
        (typeof item === 'number' && !Number.isFinite(item))
      ) {
        throw new TypeError(`${name} must contain JSON serializable values.`);
      }
      return item;
    });
    if (serialized === undefined) {
      throw new TypeError(`${name} must contain JSON serializable values.`);
    }
    return deepFreezeJsonValue(JSON.parse(serialized) as Record<string, unknown>);
  } catch (error) {
    throw new TypeError(`${name} must contain JSON serializable values.`, { cause: error });
  }
}

function deepFreezeJsonValue<T>(value: T): T {
  if (typeof value !== 'object' || value === null || Object.isFrozen(value)) {
    return value;
  }
  for (const child of Object.values(value)) {
    deepFreezeJsonValue(child);
  }
  return Object.freeze(value);
}

function isPlainRecord(value: unknown): value is Readonly<Record<string, unknown>> {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) {
    return false;
  }
  const prototype = Object.getPrototypeOf(value);
  return prototype === Object.prototype || prototype === null;
}

function normalizeTemplateFields(value: readonly string[] | undefined): readonly string[] {
  if (value === undefined) {
    return Object.freeze([]);
  }
  if (!Array.isArray(value)) {
    throw new TypeError('Task templateFields must be an array of field names.');
  }
  const seen = new Set<string>();
  for (const field of value) {
    if (typeof field !== 'string' || field.length === 0 || field.trim() !== field) {
      throw new TypeError('Task templateFields must contain non-empty field names.');
    }
    if (seen.has(field)) {
      throw new TypeError(`Task templateFields must not repeat "${field}".`);
    }
    seen.add(field);
  }
  return Object.freeze([...value]);
}

function normalizeTaskDisplayName(value: string | null | undefined, taskId: string): string {
  if (value === undefined || value === null) {
    return taskId;
  }
  if (typeof value !== 'string' || value.length === 0 || value.length > 250) {
    throw new TypeError('Task taskDisplayName must be a non-empty string of at most 250 characters or null.');
  }
  return value;
}

function normalizeTaskOperatorName(value: string | null | undefined): string | null {
  if (value === undefined || value === null) {
    return null;
  }
  if (typeof value !== 'string' || value.trim().length === 0 || value.length > 250) {
    throw new TypeError('Task operatorName must be a non-empty string of at most 250 characters or null.');
  }
  return value;
}

function normalizeMapIndexTemplate(value: string | null | undefined): string | null {
  if (value === undefined || value === null) {
    return null;
  }
  if (typeof value !== 'string') {
    throw new TypeError('Task mapIndexTemplate must be a string or null.');
  }
  return value;
}

/** @internal */
export function validateMappingParameterName(value: string): void {
  if (!/^[A-Za-z_$][A-Za-z0-9_$]*$/.test(value)) {
    throw new TypeError(`Task argument "${value}" must be a valid identifier.`);
  }
  if (
    value === 'dagId' ||
    value === 'runId' ||
    value === 'taskId' ||
    value === 'tryNumber' ||
    value === 'mapIndex' ||
    value === 'logicalDate' ||
    value === 'dataIntervalStart' ||
    value === 'dataIntervalEnd' ||
    value === 'params' ||
    value === 'xcom' ||
    value === MAPPING_KWARGS_KEY ||
    value === MAPPED_GROUP_ARGUMENTS
  ) {
    throw new TypeError(`Task argument "${value}" is reserved for task context.`);
  }
}

function isTriggerRule(value: string): value is TriggerRule {
  return (
    value === 'all_success' ||
    value === 'all_failed' ||
    value === 'all_done' ||
    value === 'all_done_setup_success' ||
    value === 'all_done_min_one_success' ||
    value === 'all_skipped' ||
    value === 'one_failed' ||
    value === 'one_success' ||
    value === 'one_done' ||
    value === 'none_failed' ||
    value === 'none_failed_min_one_success' ||
    value === 'none_skipped' ||
    value === 'always'
  );
}

function isWeightRule(value: string): value is WeightRule {
  return value === 'downstream' || value === 'upstream' || value === 'absolute';
}

export function task<T = unknown>(
  taskId: string,
  callable: TaskCallable<T>,
  options: TaskOptions = {},
): Task<T> {
  return new Task(taskId, callable, options);
}

export function sensor<T = unknown>(
  taskId: string,
  callable: SensorCallable<T>,
  options: SensorOptions = {},
): Task<T> {
  const {
    pokeIntervalMs = 60_000,
    timeoutMs = getDefaultSensorTimeoutMs(),
    mode = 'poke',
    softFail = false,
    silentFail = false,
    neverFail = false,
    exponentialBackoff = false,
    maxWaitMs = null,
    ...taskOptions
  } = options;
  const sensorOptions = normalizeSensorDefinition({
    pokeIntervalMs,
    timeoutMs,
    mode,
    softFail,
    silentFail,
    neverFail,
    exponentialBackoff,
    maxWaitMs,
  });
  return new Task<T>(taskId, callable as unknown as TaskCallable<T>, taskOptions, { sensorOptions });
}

export function branch(
  taskId: string,
  choose: TaskCallable<BranchTarget>,
  options: TaskOptions = {},
): Task<BranchTarget> {
  return new Task(taskId, choose, options, { controlFlow: { kind: 'branch' } });
}

export function shortCircuit<T = boolean>(
  taskId: string,
  condition: TaskCallable<T>,
  options: ShortCircuitOptions = {},
): Task<T> {
  const { ignoreDownstreamTriggerRules = true, ...taskOptions } = options;
  if (typeof ignoreDownstreamTriggerRules !== 'boolean') {
    throw new TypeError('Short-circuit ignoreDownstreamTriggerRules must be a boolean.');
  }
  return new Task(taskId, condition, taskOptions, {
    controlFlow: { kind: 'shortCircuit', ignoreDownstreamTriggerRules },
  });
}

function normalizeSensorDefinition(options: SensorDefinition): SensorDefinition {
  const silentFail = options.silentFail === undefined ? false : options.silentFail;
  const neverFail = options.neverFail === undefined ? false : options.neverFail;
  if (!Number.isSafeInteger(options.pokeIntervalMs) || options.pokeIntervalMs < 1) {
    throw new RangeError('Sensor pokeIntervalMs must be a positive safe integer.');
  }
  if (!Number.isSafeInteger(options.timeoutMs) || options.timeoutMs < 0) {
    throw new RangeError('Sensor timeoutMs must be a non-negative safe integer.');
  }
  if (options.mode !== 'poke' && options.mode !== 'reschedule') {
    throw new TypeError(`Unsupported sensor mode: ${String(options.mode)}`);
  }
  if (typeof options.softFail !== 'boolean' || typeof options.exponentialBackoff !== 'boolean' ||
      typeof silentFail !== 'boolean' || typeof neverFail !== 'boolean') {
    throw new TypeError('Sensor failure and backoff options must be booleans.');
  }
  if (options.softFail && neverFail) throw new TypeError('Sensor softFail and neverFail are mutually exclusive.');
  if (options.maxWaitMs !== null && (!Number.isSafeInteger(options.maxWaitMs) || options.maxWaitMs < 1)) {
    throw new RangeError('Sensor maxWaitMs must be a positive safe integer or null.');
  }
  return Object.freeze({ ...options, silentFail, neverFail });
}

function normalizeTaskControlFlow(value: TaskControlFlow | null | undefined): TaskControlFlow | null {
  if (value === undefined || value === null) {
    return null;
  }
  if (value.kind === 'branch') {
    return Object.freeze({ kind: 'branch' });
  }
  if (
    value.kind === 'condition' &&
    (value.whenTrueTaskId === null || typeof value.whenTrueTaskId === 'string') &&
    (value.whenFalseTaskId === null || typeof value.whenFalseTaskId === 'string')
  ) {
    if (value.whenTrueTaskId !== null) {
      validateIdentifier('Condition true-branch task ID', value.whenTrueTaskId);
    }
    if (value.whenFalseTaskId !== null) {
      validateIdentifier('Condition false-branch task ID', value.whenFalseTaskId);
    }
    return Object.freeze({
      kind: 'condition',
      whenTrueTaskId: value.whenTrueTaskId,
      whenFalseTaskId: value.whenFalseTaskId,
    });
  }
  if (value.kind === 'switch' && Array.isArray(value.targetTaskIds)) {
    const targetTaskIds = value.targetTaskIds.map((taskId) => {
      if (typeof taskId !== 'string') {
        throw new TypeError('Switch target task IDs must be strings.');
      }
      validateIdentifier('Switch target task ID', taskId);
      return taskId;
    });
    if (new Set(targetTaskIds).size !== targetTaskIds.length) {
      throw new TypeError('Switch target task IDs must be unique.');
    }
    return Object.freeze({ kind: 'switch', targetTaskIds: Object.freeze(targetTaskIds) });
  }
  if (value.kind === 'shortCircuit' && typeof value.ignoreDownstreamTriggerRules === 'boolean') {
    return Object.freeze({
      kind: 'shortCircuit',
      ignoreDownstreamTriggerRules: value.ignoreDownstreamTriggerRules,
    });
  }
  throw new TypeError('Task control flow definition is invalid.');
}

export { TaskSkippedError } from './error-definitions.js';

export function skipTask(reason?: string): never {
  throw new TaskSkippedError(reason);
}

export { TaskFailedError } from './error-definitions.js';

export { UnmappableXComLengthPushedError } from './error-definitions.js';

export { UnmappableXComTypePushedError } from './error-definitions.js';

export { XComForMappingNotPushedError } from './error-definitions.js';

export { TaskInstanceLostError } from './error-definitions.js';

export function failTask(reason?: string): never {
  throw new TaskFailedError(reason);
}
