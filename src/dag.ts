import { mappingInputOutputs, Task, validateIdentifier } from './task.js';
import { validateGroupInputs } from './mapped-group-input.js';
import type { TaskMappingInputDefinition } from './task.js';
import type { TaskOptions } from './task.js';
import type { SensorDefinition } from './task.js';
import type { TemplateFilterFunction } from './task.js';
import type { TaskControlFlow } from './task.js';
import { TaskGroup } from './task-group.js';
import type { TaskGroupDefinition } from './task-group.js';
import { isTaskGroupDependency } from './task-group-types.js';
import type { TaskDependency } from './task-group-types.js';
import { getEdgeLabelsFrom, getEdgeLabelsTo } from './edge-labels.js';
import {
  Asset,
  AssetAlias,
  AssetExpression,
  assetScheduleHasConjunction,
  getAssetScheduleDefinitions,
  normalizeAssetSchedule,
  serializeAssetReference,
  serializeAssetSchedule,
} from './assets.js';
import type {
  AssetDefinition,
  AssetReference,
  AssetReferenceDefinition,
  AssetSchedule as AssetScheduleInput,
  AssetScheduleDefinition,
} from './assets.js';
import { AssetTimeSchedule, PartitionedAssetTimetable } from './asset-timetables.js';
import { CronDataIntervalTimetable, CronTriggerTimetable } from './timetable/cron.js';
import { ContinuousTimetable, OnceTimetable } from './timetable/simple.js';
import type { AssetTimeScheduleInput, AssetTimeScheduleMode, DAGSchedule, Timetable } from './timetable/types.js';
import type { TimetableDefinition } from './timetable/types.js';
import { serializeTimetable } from './timetable/serialization.js';
import type { DagRunType, TriggerRule, WeightRule } from './types.js';
import { normalizeTaskCallbacks } from './callbacks.js';
import type { TaskCallback, TaskCallbackInput } from './callbacks.js';
import { normalizeParams } from './params.js';
import { getParamDefaults } from './params.js';
import { getSetupTaskIdsByTaskId, getTeardownScopeTaskIdsByTaskId } from './setup-teardown.js';
import {
  getAirflowConfigBoolean,
  getDefaultMaxActiveRunsPerDag,
  getDefaultMaxActiveTasksPerDag,
  getDefaultMaxConsecutiveFailedDagRuns,
  getDefaultTimezone,
} from './config.js';
import type { ParamsDefinition, ParamsInput } from './params.js';
import type { JsonValue } from './triggers.js';
import { normalizeDeadlineAlerts } from './deadlines.js';
import type { DeadlineAlert, DeadlineAlertDefinition } from './deadlines.js';

export interface DAGOptions {
  readonly dagId: string;
  readonly tasks: readonly (Task<unknown> | TaskGroup<unknown>)[];
  readonly description?: string;
  readonly dagDisplayName?: string | null;
  readonly teamName?: string | null;
  readonly owner?: string | readonly string[];
  readonly ownerLinks?: Readonly<Record<string, string>> | null;
  readonly tags?: readonly string[];
  readonly docMd?: string | null;
  readonly dagRunTimeoutMs?: number | null;
  readonly deadline?: DeadlineAlert | readonly DeadlineAlert[] | null;
  readonly isPausedUponCreation?: boolean | null;
  readonly renderTemplateAsNativeObj?: boolean;
  readonly templateSearchPath?: string | readonly string[] | null;
  readonly userDefinedMacros?: Readonly<Record<string, unknown>>;
  readonly userDefinedFilters?: Readonly<Record<string, TemplateFilterFunction>>;
  readonly defaultArgs?: Readonly<TaskOptions> | Readonly<Record<string, unknown>> | null;
  readonly schedule?: DAGSchedule;
  readonly startDate?: Date;
  readonly endDate?: Date;
  readonly catchup?: boolean;
  readonly failFast?: boolean;
  readonly timezone?: string;
  readonly maxActiveRuns?: number;
  readonly maxActiveTasks?: number;
  readonly maxConsecutiveFailedDagRuns?: number | null;
  readonly batchAssetEvents?: boolean;
  readonly disableBundleVersioning?: boolean;
  readonly rerunWithLatestVersion?: boolean | null;
  readonly allowedRunTypes?: DagRunType | readonly DagRunType[] | null;
  readonly onSuccessCallback?: TaskCallbackInput;
  readonly onFailureCallback?: TaskCallbackInput;
  readonly params?: ParamsInput;
}

export interface DAGDefinition {
  readonly serializationVersion?: number;
  readonly dagId: string;
  readonly description: string;
  readonly dagDisplayName?: string;
  readonly teamName?: string | null;
  readonly maxConsecutiveFailedDagRuns?: number;
  readonly owners?: readonly string[];
  readonly ownerLinks?: Readonly<Record<string, string>> | null;
  readonly docMd?: string | null;
  readonly dagRunTimeoutMs?: number | null;
  readonly deadline?: readonly DeadlineAlertDefinition[];
  readonly isPausedUponCreation?: boolean | null;
  readonly renderTemplateAsNativeObj?: boolean;
  readonly templateSearchPath?: readonly string[] | null;
  readonly defaultArgs?: Readonly<Record<string, unknown>> | null;
  readonly tags: readonly string[];
  readonly schedule: string | null;
  readonly scheduleDescription: string | null;
  readonly timetablePartitioned?: boolean;
  readonly timetablePeriodic: boolean;
  readonly startDate: string | null;
  readonly endDate: string | null;
  readonly catchup: boolean;
  readonly failFast?: boolean;
  readonly timezone: string;
  readonly timetableDefinition: TimetableDefinition | null;
  readonly assetScheduleDefinition: AssetScheduleDefinition | null;
  readonly assetTimeMode?: AssetTimeScheduleMode | null;
  readonly batchAssetEvents: boolean;
  readonly disableBundleVersioning?: boolean;
  readonly rerunWithLatestVersion: boolean | null;
  readonly allowedRunTypes?: readonly DagRunType[] | null;
  readonly params: ParamsDefinition;
  readonly assets: readonly AssetDefinition[];
  readonly edgeInfo?: EdgeInfoDefinition;
  readonly maxActiveRuns: number;
  readonly maxActiveTasks: number;
  readonly hasOnSuccessCallback?: boolean;
  readonly hasOnFailureCallback?: boolean;
  readonly hasUserDefinedMacros?: boolean;
  readonly hasUserDefinedFilters?: boolean;
  readonly tasks: readonly TaskDefinition[];
  readonly taskGroups: readonly TaskGroupDefinition[];
}

export type EdgeInfoDefinition = Readonly<
  Record<string, Readonly<Record<string, { readonly label: string | null }>>>
>;

export interface TaskDefinition {
  readonly taskId: string;
  readonly owner?: string;
  readonly startDate?: string | null;
  readonly endDate?: string | null;
  readonly taskIdPrefix?: string | null;
  readonly taskDisplayName?: string;
  readonly operatorName?: string | null;
  readonly groupPath: string | null;
  readonly mappedGroupId?: string;
  readonly loopGroupId?: string | null;
  readonly loopGate?: boolean;
  readonly upstreamTaskIds: readonly string[];
  readonly upstreamSetupTaskIds?: readonly string[];
  readonly teardownSetupTaskIds?: readonly string[];
  readonly retries: number;
  readonly retryDelayMs: number;
  readonly retryExponentialBackoff?: number;
  readonly maxRetryDelayMs?: number | null;
  readonly hasOnExecuteCallback?: boolean;
  readonly hasOnSuccessCallback?: boolean;
  readonly hasOnFailureCallback?: boolean;
  readonly hasOnRetryCallback?: boolean;
  readonly hasOnSkippedCallback?: boolean;
  readonly hasRetryPolicy?: boolean;
  readonly executionTimeoutMs?: number | null;
  readonly triggerRule: TriggerRule;
  readonly dependsOnPast?: boolean;
  readonly waitForDownstream?: boolean;
  readonly ignoreFirstDependsOnPast?: boolean;
  readonly setup: boolean;
  readonly teardown: boolean;
  readonly onFailureFailDagRun?: boolean;
  readonly returnsDagResult?: boolean;
  readonly doXcomPush?: boolean;
  readonly multipleOutputs?: boolean;
  readonly executor?: string | null;
  readonly queue?: string;
  readonly pool: string;
  readonly poolIsDefault?: boolean;
  readonly poolSlots: number;
  readonly maxActiveTisPerDag?: number | null;
  readonly maxActiveTisPerDagRun?: number | null;
  readonly priorityWeight: number;
  readonly weightRule: WeightRule;
  readonly partialArguments: Readonly<Record<string, unknown>>;
  readonly templateFields?: readonly string[];
  readonly mapIndexTemplate?: string | null;
  readonly mappingInputs: readonly TaskMappingInputDefinition[];
  readonly sensor: SensorDefinition | null;
  readonly externalClearMarkerDepth?: number;
  readonly controlFlow?: TaskControlFlow;
  readonly params: ParamsDefinition;
  readonly inlets: readonly AssetReferenceDefinition[];
  readonly outlets: readonly AssetReferenceDefinition[];
  readonly extraLinks?: readonly string[];
}

export class DAG {
  readonly dagId: string;
  readonly description: string;
  readonly dagDisplayName: string;
  readonly teamName: string | null;
  readonly owners: readonly string[] | undefined;
  readonly ownerLinks: Readonly<Record<string, string>> | null | undefined;
  readonly docMd: string | null | undefined;
  readonly dagRunTimeoutMs: number | null | undefined;
  readonly deadline: readonly DeadlineAlert[];
  readonly isPausedUponCreation: boolean | null | undefined;
  readonly renderTemplateAsNativeObj: boolean | undefined;
  readonly templateSearchPath: readonly string[] | null | undefined;
  readonly defaultArgs: Readonly<Record<string, unknown>> | null | undefined;
  readonly tasks: readonly Task<unknown>[];
  readonly tags: readonly string[];
  readonly topologicalOrder: readonly Task<unknown>[];
  readonly leaves: readonly Task<unknown>[];
  readonly runStateLeaves: readonly Task<unknown>[];
  readonly schedule: DAGSchedule;
  readonly timetable: Timetable | null;
  readonly assetSchedule: AssetReference | AssetExpression | null;
  readonly assetTimeSchedule: AssetTimeSchedule | null;
  readonly partitionedAssetTimetable: PartitionedAssetTimetable | null;
  readonly assetTimeMode: AssetTimeScheduleMode | null;
  readonly batchAssetEvents: boolean;
  readonly disableBundleVersioning: boolean;
  readonly rerunWithLatestVersion: boolean | null;
  readonly allowedRunTypes: readonly DagRunType[] | null | undefined;
  readonly params: Readonly<Record<string, JsonValue>>;
  readonly paramDefinitions: ParamsDefinition;
  readonly assets: readonly AssetDefinition[];
  readonly startDate: Date | null;
  readonly endDate: Date | null;
  readonly catchup: boolean;
  readonly failFast: boolean;
  readonly timezone: string;
  readonly userDefinedMacros: Readonly<Record<string, unknown>>;
  readonly userDefinedFilters: Readonly<Record<string, TemplateFilterFunction>>;
  readonly maxActiveRuns: number;
  readonly maxActiveTasks: number;
  readonly maxConsecutiveFailedDagRuns: number;
  readonly onSuccessCallbacks: readonly TaskCallback[];
  readonly onFailureCallbacks: readonly TaskCallback[];
  readonly taskGroups: readonly TaskGroup<unknown>[];
  readonly edgeInfo: EdgeInfoDefinition;

  readonly #tasksById: ReadonlyMap<string, Task<unknown>>;
  readonly #upstreamSetupTasksByTaskId: ReadonlyMap<string, readonly Task<unknown>[]>;
  readonly #teardownScopeTasksByTaskId: ReadonlyMap<string, readonly Task<unknown>[]>;

  constructor(options: DAGOptions) {
    validateIdentifier('DAG ID', options.dagId);
    this.dagId = options.dagId;
    if (options.description != null && typeof options.description !== 'string') {
      throw new TypeError('DAG description must be a string or null.');
    }
    this.description = options.description ?? '';
    this.dagDisplayName = normalizeDAGDisplayName(options.dagDisplayName, this.dagId);
    this.teamName = normalizeDAGTeamName(options.teamName);
    this.ownerLinks = normalizeOwnerLinks(options.ownerLinks);
    if (options.docMd !== undefined && options.docMd !== null && typeof options.docMd !== 'string') {
      throw new TypeError('DAG docMd must be a string or null.');
    }
    this.docMd = options.docMd;
    if (
      options.dagRunTimeoutMs !== undefined && options.dagRunTimeoutMs !== null &&
      (!Number.isSafeInteger(options.dagRunTimeoutMs) || options.dagRunTimeoutMs < 0)
    ) {
      throw new RangeError('DAG dagRunTimeoutMs must be a finite non-negative number or null.');
    }
    this.dagRunTimeoutMs = options.dagRunTimeoutMs;
    this.deadline = normalizeDeadlineAlerts(options.deadline);
    if (
      options.isPausedUponCreation !== undefined && options.isPausedUponCreation !== null &&
      typeof options.isPausedUponCreation !== 'boolean'
    ) {
      throw new TypeError('DAG isPausedUponCreation must be a boolean or null.');
    }
    this.isPausedUponCreation = options.isPausedUponCreation;
    if (
      options.renderTemplateAsNativeObj !== undefined &&
      typeof options.renderTemplateAsNativeObj !== 'boolean'
    ) {
      throw new TypeError('DAG renderTemplateAsNativeObj must be a boolean.');
    }
    this.renderTemplateAsNativeObj = options.renderTemplateAsNativeObj;
    this.templateSearchPath = normalizeTemplateSearchPath(options.templateSearchPath);
    this.userDefinedMacros = normalizeUserDefinedMacros(options.userDefinedMacros);
    this.userDefinedFilters = normalizeUserDefinedFilters(options.userDefinedFilters);
    this.defaultArgs = normalizeDefaultArgs(options.defaultArgs);
    this.paramDefinitions = normalizeParams(options.params, `DAG "${this.dagId}" params`);
    this.params = getParamDefaults(this.paramDefinitions);
    this.tags = normalizeDAGTags(options.tags);
    const flattened = flattenTaskInputs(options.tasks);
    if (this.defaultArgs != null) {
      for (const task of flattened.tasks) task.applyDagDefaults(this.defaultArgs as TaskOptions);
    }
    this.tasks = Object.freeze(flattened.tasks);
    this.owners = normalizeDAGOwners(options.owner ?? (
      this.tasks.length === 0 ? undefined : this.tasks.map((task) => task.owner)
    ));
    this.taskGroups = Object.freeze(flattened.groups);
    for (const group of this.taskGroups) {
      group.assertAvailableForDag();
    }
    this.schedule = options.schedule ?? null;
    this.partitionedAssetTimetable = this.schedule instanceof PartitionedAssetTimetable
      ? this.schedule
      : null;
    this.assetTimeSchedule = this.schedule instanceof AssetTimeSchedule
      ? this.schedule
      : isAssetTimeScheduleInput(this.schedule)
        ? new AssetTimeSchedule(this.schedule.mode, this.schedule)
        : null;
    this.assetTimeMode = this.assetTimeSchedule?.mode ?? null;
    this.assetSchedule = this.assetTimeSchedule?.assets ?? (
      this.partitionedAssetTimetable?.assets ??
      (isAssetScheduleInput(this.schedule) ? normalizeAssetSchedule(this.schedule) : null)
    );
    if (options.batchAssetEvents !== undefined && typeof options.batchAssetEvents !== 'boolean') {
      throw new TypeError('DAG batchAssetEvents must be a boolean.');
    }
    if (this.assetSchedule === null && options.batchAssetEvents !== undefined) {
      throw new TypeError('DAG batchAssetEvents requires an asset schedule.');
    }
    if (
      this.assetSchedule !== null &&
      options.batchAssetEvents === false &&
      assetScheduleHasConjunction(this.assetSchedule)
    ) {
      throw new TypeError('Asset AND schedules require batchAssetEvents to be enabled.');
    }
    if (
      this.partitionedAssetTimetable !== null &&
      options.batchAssetEvents !== undefined &&
      options.batchAssetEvents !== this.partitionedAssetTimetable.batchAssetEvents
    ) {
      throw new TypeError('DAG batchAssetEvents must match the PartitionedAssetTimetable setting.');
    }
    const defaultBatchAssetEvents = getAirflowConfigBoolean('scheduler', 'batch_asset_events') ?? false;
    this.batchAssetEvents = this.partitionedAssetTimetable?.batchAssetEvents ?? (
      this.assetSchedule === null
        ? false
        : assetScheduleHasConjunction(this.assetSchedule) ||
          (options.batchAssetEvents ?? defaultBatchAssetEvents)
    );
    if (options.disableBundleVersioning !== undefined && typeof options.disableBundleVersioning !== 'boolean') {
      throw new TypeError('DAG disableBundleVersioning must be a boolean.');
    }
    this.disableBundleVersioning = options.disableBundleVersioning ??
      getAirflowConfigBoolean('dag_processor', 'disable_bundle_versioning') ?? false;
    if (options.rerunWithLatestVersion !== undefined && options.rerunWithLatestVersion !== null &&
        typeof options.rerunWithLatestVersion !== 'boolean') {
      throw new TypeError('DAG rerunWithLatestVersion must be a boolean or null.');
    }
    this.rerunWithLatestVersion = options.rerunWithLatestVersion ?? null;
    this.allowedRunTypes = normalizeAllowedRunTypes(options.allowedRunTypes);
    this.timezone = options.timezone ?? getDefaultTimezone();
    validateTimezone(this.timezone);
    this.startDate = cloneOptionalDate('startDate', options.startDate ?? (this.defaultArgs?.startDate as Date | undefined));
    this.endDate = cloneOptionalDate('endDate', options.endDate);
    if (
      this.startDate !== null &&
      this.endDate !== null &&
      this.startDate.getTime() > this.endDate.getTime()
    ) {
      throw new RangeError('DAG startDate must not be after endDate.');
    }
    for (const task of this.tasks) task.applyDagDateBounds(this.startDate, this.endDate);
    this.catchup = options.catchup ?? getAirflowConfigBoolean('scheduler', 'catchup_by_default') ?? false;
    if (typeof this.catchup !== 'boolean') {
      throw new TypeError('DAG catchup must be a boolean.');
    }
    if (options.failFast !== undefined && typeof options.failFast !== 'boolean') {
      throw new TypeError('DAG failFast must be a boolean.');
    }
    this.failFast = options.failFast ?? false;
    this.timetable = this.partitionedAssetTimetable ?? this.assetTimeSchedule?.timetable ?? (
      this.assetSchedule === null
        ? resolveTimetable(this.schedule as string | Timetable | null, this.timezone)
        : null
    );
    this.assets = Object.freeze(collectAssetDefinitions(this.tasks, this.assetSchedule));
    const configuredMaxActiveRuns = options.maxActiveRuns ?? getDefaultMaxActiveRunsPerDag();
    if (!Number.isSafeInteger(configuredMaxActiveRuns) || configuredMaxActiveRuns < 1) {
      throw new RangeError('DAG maxActiveRuns must be a positive safe integer.');
    }
    const timetableActiveRunsLimit = this.timetable?.activeRunsLimit;
    if (
      timetableActiveRunsLimit !== undefined &&
      (!Number.isSafeInteger(timetableActiveRunsLimit) || timetableActiveRunsLimit < 1)
    ) {
      throw new RangeError('Timetable activeRunsLimit must be a positive safe integer.');
    }
    this.maxActiveRuns = Math.min(configuredMaxActiveRuns, timetableActiveRunsLimit ?? configuredMaxActiveRuns);
    this.maxActiveTasks = options.maxActiveTasks ?? getDefaultMaxActiveTasksPerDag();
    if (!Number.isSafeInteger(this.maxActiveTasks) || this.maxActiveTasks < 1) {
      throw new RangeError('DAG maxActiveTasks must be a positive safe integer.');
    }
    this.maxConsecutiveFailedDagRuns = options.maxConsecutiveFailedDagRuns ??
      getDefaultMaxConsecutiveFailedDagRuns();
    if (!Number.isSafeInteger(this.maxConsecutiveFailedDagRuns) || this.maxConsecutiveFailedDagRuns < 0) {
      throw new RangeError('DAG maxConsecutiveFailedDagRuns must be a non-negative safe integer.');
    }
    this.onSuccessCallbacks = normalizeTaskCallbacks(options.onSuccessCallback, 'DAG onSuccessCallback');
    this.onFailureCallbacks = normalizeTaskCallbacks(options.onFailureCallback, 'DAG onFailureCallback');

    const tasksById = new Map<string, Task<unknown>>();
    const includedTasks = new Set(this.tasks);
    const includedGroupIds = new Set(this.taskGroups.map((group) => group.groupId));
    const groupsById = new Map(this.taskGroups.map((group) => [group.groupId, group] as const));
    const reservedNodeIds = new Set<string>();
    for (const group of this.taskGroups) {
      for (const nodeId of [group.groupId, group.upstreamJoinId, group.downstreamJoinId]) {
        if (reservedNodeIds.has(nodeId)) {
          throw new Error(`DAG "${this.dagId}" contains duplicate task or TaskGroup ID "${nodeId}".`);
        }
        reservedNodeIds.add(nodeId);
      }
    }
    const loopGroups = this.taskGroups.filter((group) => group.loopDefinition !== null);

    for (const loopGroup of loopGroups) {
      if (loopGroup.groups.slice(1).some((group) => group.loopDefinition !== null)) {
        throw new Error(`TaskGroup loop "${loopGroup.groupId}" cannot contain another loop.`);
      }
      for (let parentId = loopGroup.parentGroupId; parentId !== null;) {
        const parent = groupsById.get(parentId);
        if (parent === undefined) {
          break;
        }
        if (parent.loopDefinition !== null) {
          throw new Error(`TaskGroup loop "${loopGroup.groupId}" cannot be nested inside another loop.`);
        }
        parentId = parent.parentGroupId;
      }
    }

    for (const currentTask of this.tasks) {
      validateGroupInputs(currentTask.partialArguments, currentTask.groupMapping?.groupId ?? null);
      if (this.failFast && currentTask.triggerRule !== 'all_success' &&
          currentTask.triggerRule !== 'all_done_setup_success') {
        throw new TypeError(`Fail-fast DAG task "${currentTask.taskId}" must use all_success or all_done_setup_success.`);
      }
      if (currentTask.groupPath !== null && !includedGroupIds.has(currentTask.groupPath)) {
        throw new Error(
          `Task "${currentTask.taskId}" belongs to TaskGroup "${currentTask.groupPath}", which is not in DAG "${this.dagId}".`,
        );
      }
      if (tasksById.has(currentTask.taskId)) {
        throw new Error(`DAG "${this.dagId}" contains duplicate task ID "${currentTask.taskId}".`);
      }
      if (reservedNodeIds.has(currentTask.taskId)) {
        throw new Error(
          `DAG "${this.dagId}" contains duplicate task or TaskGroup ID "${currentTask.taskId}".`,
        );
      }
      reservedNodeIds.add(currentTask.taskId);
      if (currentTask.returnsDagResult && findLoopGroup(currentTask, loopGroups) !== null) {
        throw new Error(`Task "${currentTask.taskId}" inside a TaskGroup loop cannot return a DAG result.`);
      }
      currentTask.assertAvailableForDag();
      tasksById.set(currentTask.taskId, currentTask);
    }

    for (const currentTask of this.tasks) {
      currentTask.resolveSerializedMappingInputs(tasksById);
    }

    for (const currentTask of this.tasks) {
      for (const upstream of currentTask.upstreamTasks) {
        if (!includedTasks.has(upstream)) {
          throw new Error(
            `Task "${currentTask.taskId}" depends on "${upstream.taskId}", which is not in DAG "${this.dagId}".`,
          );
        }
      }
    }

    for (const currentTask of this.tasks) {
      const currentLoop = findLoopGroup(currentTask, loopGroups);
      for (const input of currentTask.mappingInputs) {
        for (const output of mappingInputOutputs(input)) {
          const sourceLoop = findLoopGroup(output.task, loopGroups);
          if (sourceLoop !== null && sourceLoop !== currentLoop) {
            throw new Error(
              `Task "${currentTask.taskId}" cannot map from loop task "${output.task.taskId}" outside the loop.`,
            );
          }
        }
      }
      for (const upstream of currentTask.upstreamTasks) {
        const upstreamLoop = findLoopGroup(upstream, loopGroups);
        if (upstreamLoop === null || upstreamLoop === currentLoop) {
          continue;
        }
        const gate = upstreamLoop.loopGateTask;
        if (gate !== null && upstream !== gate) {
          currentTask.replaceUpstreamTask(upstream, gate);
        }
      }
    }

    this.topologicalOrder = Object.freeze(this.#sortTasks());
    this.edgeInfo = collectEdgeInfo(this.tasks, this.taskGroups);
    const tasksWithDownstream = new Set<Task<unknown>>();
    const tasksWithEffectiveDownstream = new Set<Task<unknown>>();
    for (const dagTask of this.tasks) {
      for (const upstream of dagTask.upstreamTasks) {
        tasksWithDownstream.add(upstream);
        if (!dagTask.isTeardown || dagTask.onFailureFailDagRun) {
          tasksWithEffectiveDownstream.add(upstream);
        }
      }
    }
    this.leaves = Object.freeze(this.tasks.filter((dagTask) => !tasksWithDownstream.has(dagTask)));
    const effectiveLeaves = this.tasks.filter((dagTask) =>
      (!dagTask.isTeardown || dagTask.onFailureFailDagRun) && !tasksWithEffectiveDownstream.has(dagTask),
    );
    this.runStateLeaves = Object.freeze(effectiveLeaves.length === 0 ? this.leaves : effectiveLeaves);
    this.#tasksById = tasksById;
    validateTaskControlFlowTargets(this.tasks, tasksById);

    for (const dagTask of this.tasks.filter((task) => task.isTeardown)) {
      for (const setupTask of dagTask.teardownSetupTasks) {
        if (tasksById.get(setupTask.taskId) !== setupTask) {
          throw new Error(
            `Teardown task "${dagTask.taskId}" references setup task "${setupTask.taskId}" outside DAG "${this.dagId}".`,
          );
        }
      }
    }
    for (const setupTask of this.tasks.filter((dagTask) => dagTask.isSetup)) {
      for (const downstream of this.tasks.filter((dagTask) => dagTask.upstreamTasks.includes(setupTask))) {
        if (!downstream.isTeardown && downstream.triggerRule !== 'all_success') {
          throw new Error('Setup tasks must be followed by tasks using the all_success trigger rule.');
        }
      }
    }
    const setupTeardownNodes = this.tasks.map((dagTask) => ({
      taskId: dagTask.taskId,
      setup: dagTask.isSetup,
      teardown: dagTask.isTeardown,
      upstreamTaskIds: dagTask.upstreamTasks.map((upstream) => upstream.taskId),
      teardownSetupTaskIds: dagTask.isTeardown
        ? dagTask.teardownSetupTasks.map((setup) => setup.taskId)
        : [],
    }));
    const setupTaskIdsByTaskId = getSetupTaskIdsByTaskId(setupTeardownNodes);
    this.#teardownScopeTasksByTaskId = new Map(
      [...getTeardownScopeTaskIdsByTaskId(setupTeardownNodes)].map(([taskId, ids]) => [
        taskId, Object.freeze(ids.flatMap((id) => {
          const task = tasksById.get(id);
          return task === undefined ? [] : [task];
        })),
      ]),
    );
    this.#upstreamSetupTasksByTaskId = new Map(
      [...setupTaskIdsByTaskId].map(([taskId, setupTaskIds]) => [
        taskId,
        Object.freeze(setupTaskIds.flatMap((setupTaskId) => {
          const setupTask = tasksById.get(setupTaskId);
          return setupTask === undefined ? [] : [setupTask];
        })),
      ]),
    );

    for (const currentTask of this.tasks) {
      currentTask.seal(this.dagId, {
        renderTemplateAsNativeObj: this.renderTemplateAsNativeObj ?? false,
        templateSearchPath: this.templateSearchPath ?? null,
        timezone: this.timezone,
        dagParams: this.params,
        userDefinedMacros: this.userDefinedMacros,
        userDefinedFilters: this.userDefinedFilters,
      });
    }
    for (const group of this.taskGroups) {
      group.seal(this.dagId);
    }
  }

  getTask(taskId: string): Task<unknown> | undefined {
    return this.#tasksById.get(taskId);
  }

  /** @internal */
  getUpstreamSetupTasks(taskId: string): readonly Task<unknown>[] {
    return this.#upstreamSetupTasksByTaskId.get(taskId) ?? [];
  }

  /** @internal */
  getTeardownScopeTasks(taskId: string): readonly Task<unknown>[] {
    return this.#teardownScopeTasksByTaskId.get(taskId) ?? [];
  }

  toDefinition(): DAGDefinition {
    return Object.freeze({
      serializationVersion: 1,
      dagId: this.dagId,
      description: this.description,
      dagDisplayName: this.dagDisplayName,
      ...(this.teamName === null ? {} : { teamName: this.teamName }),
      maxConsecutiveFailedDagRuns: this.maxConsecutiveFailedDagRuns,
      ...(this.failFast ? { failFast: true } : {}),
      ...(this.owners === undefined ? {} : { owners: this.owners }),
      ...(this.ownerLinks === undefined ? {} : { ownerLinks: this.ownerLinks }),
      ...(this.docMd === undefined ? {} : { docMd: this.docMd }),
      ...(this.dagRunTimeoutMs === undefined ? {} : { dagRunTimeoutMs: this.dagRunTimeoutMs }),
      ...(this.deadline.length === 0
        ? {}
        : { deadline: Object.freeze(this.deadline.map((alert) => alert.toDefinition(alert.name!))) }),
      ...(this.isPausedUponCreation === undefined ? {} : { isPausedUponCreation: this.isPausedUponCreation }),
      ...(this.renderTemplateAsNativeObj === undefined
        ? {}
        : { renderTemplateAsNativeObj: this.renderTemplateAsNativeObj }),
      ...(this.templateSearchPath === undefined ? {} : { templateSearchPath: this.templateSearchPath }),
      ...(this.defaultArgs === undefined ? {} : { defaultArgs: serializeDefaultArgs(this.defaultArgs) }),
      tags: Object.freeze([...this.tags]),
      schedule: typeof this.schedule === 'string' ? this.schedule : null,
      scheduleDescription: this.assetTimeSchedule === null
        ? this.partitionedAssetTimetable !== null
          ? `${this.partitionedAssetTimetable.description}: ${describeAssetSchedule(this.partitionedAssetTimetable.assets)}`
          : this.timetable?.description ??
            (this.assetSchedule === null ? null : describeAssetSchedule(this.assetSchedule))
        : `${this.assetTimeMode === 'or' ? 'Asset or time' : 'Asset and time'} schedule: ${describeAssetSchedule(this.assetTimeSchedule.assets)}; ${this.assetTimeSchedule.timetable.description}`,
      timetablePartitioned: this.timetable?.partitioned ?? false,
      timetablePeriodic: this.timetable?.periodic ?? false,
      startDate: this.startDate?.toISOString() ?? null,
      endDate: this.endDate?.toISOString() ?? null,
      catchup: this.catchup,
      timezone: this.timezone,
      timetableDefinition: serializeTimetable(this.timetable),
      assetScheduleDefinition: this.assetSchedule === null ? null : serializeAssetSchedule(this.assetSchedule),
      assetTimeMode: this.assetTimeMode,
      batchAssetEvents: this.batchAssetEvents,
      disableBundleVersioning: this.disableBundleVersioning,
      rerunWithLatestVersion: this.rerunWithLatestVersion,
      ...(this.allowedRunTypes === undefined ? {} : { allowedRunTypes: this.allowedRunTypes }),
      params: this.paramDefinitions,
      assets: this.assets,
      edgeInfo: this.edgeInfo,
      maxActiveRuns: this.maxActiveRuns,
      maxActiveTasks: this.maxActiveTasks,
      hasOnSuccessCallback: this.onSuccessCallbacks.length > 0,
      hasOnFailureCallback: this.onFailureCallbacks.length > 0,
      hasUserDefinedMacros: Object.keys(this.userDefinedMacros).length > 0 ||
        this.tasks.some((dagTask) => dagTask.templateMacrosInBundle),
      hasUserDefinedFilters: Object.keys(this.userDefinedFilters).length > 0 ||
        this.tasks.some((dagTask) => dagTask.templateFiltersInBundle),
      taskGroups: Object.freeze(this.taskGroups.map((group) => group.toDefinition())),
      tasks: Object.freeze(
        this.tasks.map((dagTask) =>
          Object.freeze({
            taskId: dagTask.taskId,
            owner: dagTask.owner,
            ...(dagTask.startDate === null ? {} : { startDate: dagTask.startDate.toISOString() }),
            ...(dagTask.endDate === null ? {} : { endDate: dagTask.endDate.toISOString() }),
            taskIdPrefix: dagTask.taskIdPrefix,
            taskDisplayName: dagTask.taskDisplayName,
            ...(dagTask.operatorName === null ? {} : { operatorName: dagTask.operatorName }),
            groupPath: dagTask.groupPath,
            ...(dagTask.groupMapping === null ? {} : { mappedGroupId: dagTask.groupMapping.groupId }),
            loopGroupId: findLoopGroup(
              dagTask,
              this.taskGroups.filter((group) => group.loopDefinition !== null),
            )?.groupId ?? null,
            loopGate: this.taskGroups.some((group) => group.loopGateTask === dagTask),
            upstreamTaskIds: Object.freeze(dagTask.upstreamTasks.map((upstream) => upstream.taskId)),
            upstreamSetupTaskIds: Object.freeze(
              this.getUpstreamSetupTasks(dagTask.taskId).map((setupTask) => setupTask.taskId),
            ),
            ...(dagTask.isTeardown
              ? { teardownSetupTaskIds: Object.freeze(
                  dagTask.teardownSetupTasks.map((setupTask) => setupTask.taskId),
                ) }
              : {}),
            retries: dagTask.retries,
            retryDelayMs: dagTask.retryDelayMs,
            retryExponentialBackoff: dagTask.retryExponentialBackoff,
            maxRetryDelayMs: dagTask.maxRetryDelayMs,
            hasOnExecuteCallback: dagTask.onExecuteCallbacks.length > 0,
            hasOnSuccessCallback: dagTask.onSuccessCallbacks.length > 0,
            hasOnFailureCallback: dagTask.onFailureCallbacks.length > 0,
            hasOnRetryCallback: dagTask.onRetryCallbacks.length > 0,
            hasOnSkippedCallback: dagTask.onSkippedCallbacks.length > 0,
            hasRetryPolicy: dagTask.retryPolicy !== null || dagTask.retryPolicyInBundle,
            executionTimeoutMs: dagTask.executionTimeoutMs,
            triggerRule: dagTask.triggerRule,
            ...(dagTask.dependsOnPast ? { dependsOnPast: true } : {}),
            ...(dagTask.waitForDownstream ? { waitForDownstream: true } : {}),
            ...(dagTask.ignoreFirstDependsOnPast ? { ignoreFirstDependsOnPast: true } : {}),
            setup: dagTask.isSetup,
            teardown: dagTask.isTeardown,
            ...(dagTask.onFailureFailDagRun ? { onFailureFailDagRun: true } : {}),
            ...(dagTask.returnsDagResult ? { returnsDagResult: true } : {}),
            doXcomPush: dagTask.doXcomPush,
            multipleOutputs: dagTask.multipleOutputs,
            executor: dagTask.executor,
            queue: dagTask.queue,
            pool: dagTask.pool,
            ...(dagTask.poolIsDefault || dagTask.pool === 'default_pool' ? { poolIsDefault: dagTask.poolIsDefault } : {}),
            poolSlots: dagTask.poolSlots,
            ...(dagTask.maxActiveTisPerDag === null ? {} : { maxActiveTisPerDag: dagTask.maxActiveTisPerDag }),
            ...(dagTask.maxActiveTisPerDagRun === null ? {} : { maxActiveTisPerDagRun: dagTask.maxActiveTisPerDagRun }),
            priorityWeight: dagTask.priorityWeight,
            weightRule: dagTask.weightRule,
            partialArguments: Object.freeze({ ...dagTask.partialArguments }),
            templateFields: dagTask.templateFields,
            mapIndexTemplate: dagTask.mapIndexTemplate,
            mappingInputs: dagTask.getMappingInputDefinitions(),
            sensor: dagTask.sensorOptions,
            ...(dagTask.externalClearMarkerDepth === null ? {} : { externalClearMarkerDepth: dagTask.externalClearMarkerDepth }),
            ...(dagTask.controlFlow === null ? {} : { controlFlow: dagTask.controlFlow }),
            params: dagTask.paramDefinitions,
            inlets: Object.freeze(dagTask.inlets.map(serializeAssetReference)),
            outlets: Object.freeze(dagTask.outlets.map(serializeAssetReference)),
            ...(dagTask.extraLinks.length === 0 ? {} : { extraLinks: dagTask.extraLinks }),
          }),
        ),
      ),
    });
  }

  #sortTasks(): Task<unknown>[] {
    const downstream = new Map<Task<unknown>, Task<unknown>[]>();
    const inDegree = new Map<Task<unknown>, number>();

    for (const currentTask of this.tasks) {
      downstream.set(currentTask, []);
      inDegree.set(currentTask, currentTask.upstreamTasks.length);
    }

    for (const currentTask of this.tasks) {
      for (const upstream of currentTask.upstreamTasks) {
        downstream.get(upstream)?.push(currentTask);
      }
    }

    const ready = this.tasks.filter((currentTask) => inDegree.get(currentTask) === 0);
    const order: Task<unknown>[] = [];

    for (let index = 0; index < ready.length; index += 1) {
      const currentTask = ready[index];
      if (currentTask === undefined) {
        continue;
      }
      order.push(currentTask);

      for (const child of downstream.get(currentTask) ?? []) {
        const childDegree = inDegree.get(child);
        if (childDegree === undefined) {
          continue;
        }
        inDegree.set(child, childDegree - 1);
        if (childDegree === 1) {
          ready.push(child);
        }
      }
    }

    if (order.length !== this.tasks.length) {
      const orderedTasks = new Set(order);
      const cycleTasks = this.tasks
        .filter((currentTask) => !orderedTasks.has(currentTask))
        .map((currentTask) => currentTask.taskId);
      throw new Error(`DAG "${this.dagId}" contains a dependency cycle involving: ${cycleTasks.join(', ')}.`);
    }

    return order;
  }
}

function findLoopGroup(
  task: Task<unknown>,
  loopGroups: readonly TaskGroup<unknown>[],
): TaskGroup<unknown> | null {
  return loopGroups.find((group) => group.tasks.includes(task)) ?? null;
}

function validateTaskControlFlowTargets(
  tasks: readonly Task<unknown>[],
  tasksById: ReadonlyMap<string, Task<unknown>>,
): void {
  for (const controller of tasks) {
    const controlFlow = controller.controlFlow;
    if (controlFlow === null || controlFlow.kind === 'branch' || controlFlow.kind === 'shortCircuit') {
      continue;
    }
    let targetTaskIds: readonly string[];
    if (controlFlow.kind === 'condition') {
      if (controlFlow.whenTrueTaskId === null) {
        throw new TypeError(`Condition task "${controller.taskId}" must define a true branch.`);
      }
      if (
        controlFlow.whenFalseTaskId !== null &&
        controlFlow.whenTrueTaskId === controlFlow.whenFalseTaskId
      ) {
        throw new TypeError(`Condition task "${controller.taskId}" cannot use the same task for both branches.`);
      }
      targetTaskIds = [controlFlow.whenTrueTaskId, controlFlow.whenFalseTaskId].filter(
        (taskId): taskId is string => taskId !== null,
      );
    } else {
      if (controlFlow.targetTaskIds.length === 0) {
        throw new TypeError(`Switch task "${controller.taskId}" must define at least one case.`);
      }
      targetTaskIds = controlFlow.targetTaskIds;
    }
    for (const taskId of targetTaskIds) {
      const target = tasksById.get(taskId);
      if (target === undefined) {
        throw new TypeError(`Control flow task "${controller.taskId}" references unknown task "${taskId}".`);
      }
      if (!target.upstreamTasks.includes(controller)) {
        throw new TypeError(
          `Control flow target "${taskId}" must depend directly on task "${controller.taskId}".`,
        );
      }
    }
  }
}

function normalizeDAGOwners(owner: DAGOptions['owner']): readonly string[] | undefined {
  if (owner === undefined) {
    return undefined;
  }
  if (typeof owner !== 'string' && (!Array.isArray(owner) || owner.some((value) => typeof value !== 'string'))) {
    throw new TypeError('DAG owner must be a string or a list of strings.');
  }
  const values = (typeof owner === 'string' ? [owner] : owner)
    .flatMap((value) => value.split(','))
    .map((value) => value.trim())
    .filter((value) => value.length > 0);
  if (values.some((value) => value.length > 500)) {
    throw new RangeError('DAG owner names must not exceed 500 characters.');
  }
  return Object.freeze([...new Set(values)]);
}

function normalizeDAGTags(tags: unknown): readonly string[] {
  if (tags == null) return Object.freeze([]);
  const values = typeof tags === 'string' ? [tags] : tags;
  if (!Array.isArray(values) || values.some((tag) => typeof tag !== 'string' || tag.length > 100)) {
    throw new TypeError('DAG tags must be strings of at most 100 characters.');
  }
  return Object.freeze([...new Set(values as string[])]);
}

function normalizeDAGDisplayName(displayName: DAGOptions['dagDisplayName'], dagId: string): string {
  if (displayName === undefined || displayName === null) {
    return dagId;
  }
  if (typeof displayName !== 'string' || displayName.trim().length === 0) {
    throw new TypeError('DAG dagDisplayName must be a non-empty string or null.');
  }
  return displayName;
}

function normalizeDAGTeamName(teamName: DAGOptions['teamName']): string | null {
  if (teamName === undefined || teamName === null) {
    return null;
  }
  if (typeof teamName !== 'string' || teamName.length === 0 || teamName.length > 50) {
    throw new TypeError('DAG teamName must be a non-empty string of at most 50 characters or null.');
  }
  return teamName;
}

function normalizeAllowedRunTypes(
  runTypes: DAGOptions['allowedRunTypes'],
): readonly DagRunType[] | null | undefined {
  if (runTypes === undefined || runTypes === null) {
    return runTypes;
  }
  const supported = new Set<DagRunType>([
    'manual',
    'operator_triggered',
    'scheduled',
    'backfill',
    'asset_triggered',
    'asset_materialization',
  ]);
  const values: readonly DagRunType[] = typeof runTypes === 'string' ? [runTypes] : runTypes;
  if (!Array.isArray(values) || values.some((runType) => !supported.has(runType))) {
    throw new TypeError('DAG allowedRunTypes must contain supported DAG run types.');
  }
  return values.length === 0 ? null : Object.freeze([...new Set(values)]);
}

function normalizeOwnerLinks(
  ownerLinks: DAGOptions['ownerLinks'],
): Readonly<Record<string, string>> | null | undefined {
  if (ownerLinks === undefined || ownerLinks === null) {
    return ownerLinks;
  }
  if (typeof ownerLinks !== 'object' || Array.isArray(ownerLinks)) {
    throw new TypeError('DAG ownerLinks must be a string map or null.');
  }
  const entries = Object.entries(ownerLinks);
  if (entries.some(([owner, link]) => owner.length === 0 || typeof link !== 'string')) {
    throw new TypeError('DAG ownerLinks must map non-empty owner names to strings.');
  }
  return Object.freeze(Object.fromEntries(entries));
}

function normalizeTemplateSearchPath(
  searchPath: DAGOptions['templateSearchPath'],
): readonly string[] | null | undefined {
  if (searchPath === undefined || searchPath === null) {
    return searchPath;
  }
  const values = typeof searchPath === 'string' ? [searchPath] : searchPath;
  if (!Array.isArray(values) || values.some((path) => typeof path !== 'string' || path.length === 0)) {
    throw new TypeError('DAG templateSearchPath must contain non-empty strings.');
  }
  return Object.freeze([...values]);
}

function normalizeUserDefinedMacros(
  macros: DAGOptions['userDefinedMacros'],
): Readonly<Record<string, unknown>> {
  return normalizeTemplateExtensionMap(macros, 'DAG userDefinedMacros');
}

function normalizeUserDefinedFilters(
  filters: DAGOptions['userDefinedFilters'],
): Readonly<Record<string, TemplateFilterFunction>> {
  return normalizeTemplateExtensionMap(filters, 'DAG userDefinedFilters', (value) =>
    typeof value === 'function',
  );
}

function normalizeTemplateExtensionMap<T>(
  value: Readonly<Record<string, T>> | undefined,
  label: string,
  isValidValue: (value: unknown) => boolean = () => true,
): Readonly<Record<string, T>> {
  if (value === undefined) {
    return Object.freeze({});
  }
  if (value === null || typeof value !== 'object' || Array.isArray(value)) {
    throw new TypeError(`${label} must be an object map.`);
  }
  const prototype = Object.getPrototypeOf(value);
  if (prototype !== Object.prototype && prototype !== null) {
    throw new TypeError(`${label} must be a plain object map.`);
  }
  const entries = Object.entries(value);
  if (entries.some(([name, entryValue]) => name.length === 0 || !isValidValue(entryValue))) {
    throw new TypeError(`${label} must use non-empty names and valid values.`);
  }
  return Object.freeze(Object.fromEntries(entries)) as Readonly<Record<string, T>>;
}

function normalizeDefaultArgs(
  defaultArgs: DAGOptions['defaultArgs'],
): Readonly<Record<string, unknown>> | null | undefined {
  if (defaultArgs === undefined || defaultArgs === null) {
    return defaultArgs;
  }
  if (typeof defaultArgs !== 'object' || Array.isArray(defaultArgs)) {
    throw new TypeError('DAG defaultArgs must be an object or null.');
  }
  return Object.freeze(cloneDefaultArgsValue(defaultArgs, new WeakMap()) as Record<string, unknown>);
}

function cloneDefaultArgsValue(value: unknown, seen: WeakMap<object, unknown>): unknown {
  if (value === null || typeof value !== 'object') return value;
  if (value instanceof Date) return new Date(value);
  const prototype = Object.getPrototypeOf(value);
  if (!Array.isArray(value) && prototype !== Object.prototype && prototype !== null) return value;
  if (seen.has(value)) return seen.get(value);
  const copy: Record<string, unknown> | unknown[] = Array.isArray(value) ? [] : Object.create(prototype);
  seen.set(value, copy);
  for (const [key, child] of Object.entries(value)) {
    Object.defineProperty(copy, key, {
      value: cloneDefaultArgsValue(child, seen), enumerable: true, writable: true, configurable: true,
    });
  }
  return copy;
}

function serializeDefaultArgs(defaultArgs: Readonly<Record<string, unknown>> | null): Readonly<Record<string, unknown>> | null {
  if (defaultArgs === null) return null;
  const serialized = { ...defaultArgs };
  for (const key of ['startDate', 'endDate']) {
    if (serialized[key] instanceof Date) serialized[key] = serialized[key].toISOString();
  }
  for (const key of ['retryPolicy', 'onExecuteCallback', 'onSuccessCallback', 'onFailureCallback',
    'onRetryCallback', 'onSkippedCallback']) delete serialized[key];
  return Object.freeze(serialized);
}

function flattenTaskInputs(
  inputs: readonly (Task<unknown> | TaskGroup<unknown>)[],
): { readonly tasks: readonly Task<unknown>[]; readonly groups: readonly TaskGroup<unknown>[] } {
  const tasks: Task<unknown>[] = [];
  const groups: TaskGroup<unknown>[] = [];
  const includedGroups = new Set<TaskGroup<unknown>>();
  const groupIds = new Set<string>();

  for (const input of inputs) {
    if (input instanceof Task) {
      tasks.push(input);
      continue;
    }
    if (!(input instanceof TaskGroup)) {
      throw new TypeError('DAG tasks must be Task or TaskGroup instances.');
    }
    for (const group of input.groups) {
      if (includedGroups.has(group) || groupIds.has(group.groupId)) {
        throw new Error(`DAG contains duplicate TaskGroup ID "${group.groupId}".`);
      }
      includedGroups.add(group);
      groupIds.add(group.groupId);
      groups.push(group);
    }
    tasks.push(...input.tasks);
  }

  return { tasks, groups };
}

function collectEdgeInfo(
  tasks: readonly Task<unknown>[],
  groups: readonly TaskGroup<unknown>[],
): EdgeInfoDefinition {
  const nodes: readonly TaskDependency[] = [...tasks, ...groups];
  const included = new Set<TaskDependency>(nodes);
  const labels = new Map<string, Map<string, string | null>>();

  const add = (upstream: TaskDependency, downstream: TaskDependency, label: string): void => {
    if (!included.has(upstream) || !included.has(downstream)) {
      const nodeId = (node: TaskDependency): string =>
        isTaskGroupDependency(node) ? node.groupId : node.taskId;
      throw new Error(
        `Labeled edge "${nodeId(upstream)}" → "${nodeId(downstream)}" references a node outside this DAG.`,
      );
    }
    const upstreamId = isTaskGroupDependency(upstream)
      ? `${upstream.groupId}.downstream_join_id`
      : upstream.taskId;
    const downstreamId = isTaskGroupDependency(downstream)
      ? `${downstream.groupId}.upstream_join_id`
      : downstream.taskId;
    let downstreamLabels = labels.get(upstreamId);
    if (downstreamLabels === undefined) {
      downstreamLabels = new Map<string, string | null>();
      labels.set(upstreamId, downstreamLabels);
    }
    downstreamLabels.set(downstreamId, label);
  };

  for (const upstream of nodes) {
    for (const [downstream, label] of getEdgeLabelsFrom(upstream)) {
      add(upstream, downstream, label);
    }
  }
  for (const downstream of nodes) {
    for (const [upstream, label] of getEdgeLabelsTo(downstream)) {
      add(upstream, downstream, label);
    }
  }

  return Object.freeze(Object.fromEntries([...labels].map(([upstreamId, downstreamLabels]) => [
    upstreamId,
    Object.freeze(Object.fromEntries([...downstreamLabels].map(([downstreamId, label]) => [
      downstreamId,
      Object.freeze({ label }),
    ]))),
  ])));
}

function isAssetScheduleInput(schedule: DAGSchedule): schedule is AssetScheduleInput {
  return schedule instanceof Asset || schedule instanceof AssetAlias || schedule instanceof AssetExpression || Array.isArray(schedule);
}

function isAssetTimeScheduleInput(schedule: DAGSchedule): schedule is AssetTimeScheduleInput {
  if (
    typeof schedule !== 'object' ||
    schedule === null ||
    Array.isArray(schedule) ||
    !('mode' in schedule) ||
    !('timetable' in schedule)
  ) {
    return false;
  }
  return (
    (schedule.mode === 'or' || schedule.mode === 'and') &&
    typeof schedule.timetable === 'object' && schedule.timetable !== null &&
    typeof schedule.timetable.nextRunInfo === 'function'
  );
}

function collectAssetDefinitions(
  tasks: readonly Task<unknown>[],
  schedule: AssetReference | AssetExpression | null,
): AssetDefinition[] {
  const definitions = new Map<string, AssetDefinition>();
  const add = (definition: AssetDefinition): void => {
    const current = definitions.get(definition.uri);
    if (current === undefined) {
      definitions.set(definition.uri, definition);
      return;
    }
    const watchers = new Map(current.watchers.map((watcher) => [watcher.name, watcher]));
    for (const watcher of definition.watchers) {
      const existing = watchers.get(watcher.name);
      if (existing !== undefined && JSON.stringify(existing.trigger) !== JSON.stringify(watcher.trigger)) {
        throw new Error(
          `Asset "${definition.uri}" declares watcher "${watcher.name}" with different trigger specifications.`,
        );
      }
      watchers.set(watcher.name, watcher);
    }
    definitions.set(definition.uri, Object.freeze({
      ...current,
      watchers: Object.freeze([...watchers.values()]),
    }));
  };
  for (const dagTask of tasks) {
    for (const reference of [...dagTask.inlets, ...dagTask.outlets]) {
      if (reference instanceof Asset) {
        add(reference.toDefinition());
      }
    }
  }
  for (const asset of schedule === null ? [] : getAssetScheduleDefinitions(schedule)) {
    add(asset);
  }
  return [...definitions.values()];
}

function describeAssetSchedule(schedule: AssetReference | AssetExpression): string {
  if (schedule instanceof Asset) {
    return `Asset updated: ${schedule.uri}`;
  }
  if (schedule instanceof AssetAlias) {
    return `Asset alias updated: ${schedule.name}`;
  }
  const separator = schedule.operator === 'and' ? ' AND ' : ' OR ';
  const children = schedule.operands.map((operand) => describeAssetSchedule(operand));
  return `Asset schedule: ${children.join(separator)}`;
}

function resolveTimetable(schedule: string | Timetable | null, timezone: string): Timetable | null {
  if (schedule === null) {
    return null;
  }
  if (typeof schedule !== 'string') {
    return schedule;
  }
  if (schedule === '@once') {
    return new OnceTimetable();
  }
  if (schedule === '@continuous') {
    return new ContinuousTimetable();
  }
  return getAirflowConfigBoolean('scheduler', 'create_cron_data_intervals') === true
    ? new CronDataIntervalTimetable(schedule, { timezone })
    : new CronTriggerTimetable(schedule, { timezone });
}

function cloneOptionalDate(name: string, value: Date | null | undefined): Date | null {
  if (value == null) {
    return null;
  }
  if (!(value instanceof Date) || Number.isNaN(value.getTime())) {
    throw new TypeError(`DAG ${name} must be a valid Date.`);
  }
  return new Date(value);
}

function validateTimezone(timezone: string): void {
  if (timezone.length === 0) {
    throw new TypeError('DAG timezone must not be empty.');
  }
  try {
    new Intl.DateTimeFormat('en-US', { timeZone: timezone }).resolvedOptions();
  } catch (error) {
    const message = error instanceof Error ? error.message : String(error);
    throw new TypeError(`Invalid DAG timezone "${timezone}": ${message}`, { cause: error });
  }
}
