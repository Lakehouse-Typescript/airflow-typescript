import { AssetTimeSchedule, PartitionedAssetTimetable } from './asset-timetables.js';
import { deserializeAssetReference, deserializeAssetSchedule } from './assets.js';
import { AsyncCallback, DeadlineAlert, SyncCallback } from './deadlines.js';
import type { DAG, DAGDefinition, TaskDefinition } from './dag.js';
import { DAG as Dag } from './dag.js';
import type { DagTaskSourceDescriptor } from './dag-directory.js';
import { registerDagSourceDescriptor } from './dag-directory.js';
import { Param } from './params.js';
import type { ParamsDefinition, ParamsInput } from './params.js';
import { Label } from './edge-labels.js';
import { Task } from './task.js';
import type { TaskOptions } from './task.js';
import { TaskGroup } from './task-group.js';
import { deserializeTimetable } from './timetable/serialization.js';
import type { DAGSchedule } from './timetable/types.js';
import type { TaskContext } from './types.js';
import type { LoopDecision, TaskLoopContext } from './loops.js';
import { isDefaultTaskPool } from './team-ownership.js';

export function getDagDefinitionRuntimeLimitations(definition: DAGDefinition): readonly string[] {
  const limitations: string[] = [];
  if (definition.serializationVersion !== 1) {
    return Object.freeze(['a current serialized DAG definition']);
  }
  if (
    definition.scheduleDescription !== null &&
    definition.timetableDefinition === null &&
    definition.assetScheduleDefinition === null
  ) {
    limitations.push('a timetable without a serialized definition');
  }
  return Object.freeze(limitations);
}

export function deserializeDAGDefinition(
  definition: DAGDefinition,
  source?: DagTaskSourceDescriptor,
): DAG {
  const definitionsById = new Map(definition.tasks.map((task) => [task.taskId, task] as const));
  if (definitionsById.size !== definition.tasks.length) {
    throw new TypeError('Serialized DAG contains duplicate task IDs.');
  }
  const tasksById = new Map<string, Task<unknown>>();
  const groupsById = new Map<string, TaskGroup<unknown>>();
  const groupDefinitionsById = new Map(definition.taskGroups.map((group) => [group.groupId, group] as const));

  const createTask = (taskDefinition: TaskDefinition): Task<unknown> => {
    const existing = tasksById.get(taskDefinition.taskId);
    if (existing !== undefined) {
      throw new TypeError('Serialized DAG contains duplicate task ID "' + taskDefinition.taskId + '".');
    }
    const groupPath = taskDefinition.groupPath;
    const localTaskId = taskDefinition.taskIdPrefix === undefined
      ? groupPath === null
        ? taskDefinition.taskId
        : taskDefinition.taskId.slice(groupPath.length + 1)
      : taskDefinition.taskIdPrefix === null
        ? taskDefinition.taskId
        : taskDefinition.taskId.slice(taskDefinition.taskIdPrefix.length + 1);
    const options: TaskOptions = {
      owner: taskDefinition.owner ?? 'airflow',
      ...(taskDefinition.startDate == null ? {} : { startDate: new Date(taskDefinition.startDate) }),
      ...(taskDefinition.endDate == null ? {} : { endDate: new Date(taskDefinition.endDate) }),
      ...(taskDefinition.taskDisplayName === undefined ? {} : { taskDisplayName: taskDefinition.taskDisplayName }),
      ...(taskDefinition.operatorName === undefined ? {} : { operatorName: taskDefinition.operatorName }),
      retries: taskDefinition.retries,
      retryDelayMs: taskDefinition.retryDelayMs,
      ...(taskDefinition.retryExponentialBackoff === undefined
        ? {}
        : { retryExponentialBackoff: taskDefinition.retryExponentialBackoff }),
      ...(taskDefinition.maxRetryDelayMs === undefined
        ? {}
        : { maxRetryDelayMs: taskDefinition.maxRetryDelayMs }),
      ...(taskDefinition.executionTimeoutMs === undefined
        ? {}
        : { executionTimeoutMs: taskDefinition.executionTimeoutMs }),
      ...(taskDefinition.hasOnExecuteCallback === true
        ? { onExecuteCallback: noUserCodeCallback }
        : {}),
      ...(taskDefinition.hasOnSuccessCallback === true
        ? { onSuccessCallback: noUserCodeCallback }
        : {}),
      ...(taskDefinition.hasOnFailureCallback === true
        ? { onFailureCallback: noUserCodeCallback }
        : {}),
      ...(taskDefinition.hasOnRetryCallback === true
        ? { onRetryCallback: noUserCodeCallback }
        : {}),
      ...(taskDefinition.hasOnSkippedCallback === true
        ? { onSkippedCallback: noUserCodeCallback }
        : {}),
      triggerRule: taskDefinition.triggerRule,
      ...(taskDefinition.dependsOnPast === undefined ? {} : { dependsOnPast: taskDefinition.dependsOnPast }),
      ...(taskDefinition.waitForDownstream === undefined ? {} : { waitForDownstream: taskDefinition.waitForDownstream }),
      ...(taskDefinition.ignoreFirstDependsOnPast === undefined ? {} : { ignoreFirstDependsOnPast: taskDefinition.ignoreFirstDependsOnPast }),
      setup: taskDefinition.setup,
      teardown: taskDefinition.teardown,
      ...(taskDefinition.onFailureFailDagRun === undefined
        ? {}
        : { onFailureFailDagRun: taskDefinition.onFailureFailDagRun }),
      ...(taskDefinition.returnsDagResult === undefined
        ? {}
        : { returnsDagResult: taskDefinition.returnsDagResult }),
      ...(taskDefinition.doXcomPush === undefined ? {} : { doXcomPush: taskDefinition.doXcomPush }),
      ...(taskDefinition.multipleOutputs === undefined ? {} : { multipleOutputs: taskDefinition.multipleOutputs }),
      ...(taskDefinition.executor === undefined ? {} : { executor: taskDefinition.executor }),
      ...(taskDefinition.queue === undefined ? {} : { queue: taskDefinition.queue }),
      pool: taskDefinition.pool,
      poolSlots: taskDefinition.poolSlots,
      ...(taskDefinition.maxActiveTisPerDag === undefined ? {} : { maxActiveTisPerDag: taskDefinition.maxActiveTisPerDag }),
      ...(taskDefinition.maxActiveTisPerDagRun === undefined ? {} : { maxActiveTisPerDagRun: taskDefinition.maxActiveTisPerDagRun }),
      priorityWeight: taskDefinition.priorityWeight,
      weightRule: taskDefinition.weightRule,
      ...(taskDefinition.templateFields === undefined
        ? {}
        : { templateFields: taskDefinition.templateFields }),
      ...(taskDefinition.mapIndexTemplate === undefined
        ? {}
        : { mapIndexTemplate: taskDefinition.mapIndexTemplate }),
      inlets: taskDefinition.inlets.map(deserializeAssetReference),
      outlets: taskDefinition.outlets.map(deserializeAssetReference),
      ...(taskDefinition.extraLinks === undefined ? {} : { extraLinks: taskDefinition.extraLinks }),
      params: toParamsInput(taskDefinition.params),
    };
    const task = new Task(
      localTaskId,
      noUserCodeTask,
      options,
      {
        defaultsResolved: true,
        poolIsDefault: isDefaultTaskPool(taskDefinition),
        partialArguments: taskDefinition.partialArguments,
        mappingInputDefinitions: taskDefinition.mappingInputs,
        sensorOptions: taskDefinition.sensor,
        ...(taskDefinition.externalClearMarkerDepth === undefined
          ? {} : { externalClearMarkerDepth: taskDefinition.externalClearMarkerDepth }),
        ...(taskDefinition.controlFlow === undefined
          ? {}
          : { controlFlow: taskDefinition.controlFlow }),
        ...(groupPath === null ? {} : { taskGroupPath: groupPath }),
        ...(taskDefinition.taskIdPrefix === undefined ? {} : { taskIdPrefix: taskDefinition.taskIdPrefix }),
        retryPolicyInBundle: taskDefinition.hasRetryPolicy === true,
        templateMacrosInBundle: definition.hasUserDefinedMacros === true,
        templateFiltersInBundle: definition.hasUserDefinedFilters === true,
      },
    );
    if (task.taskId !== taskDefinition.taskId || task.groupPath !== taskDefinition.groupPath) {
      throw new TypeError(`Serialized task "${taskDefinition.taskId}" has inconsistent task or group IDs.`);
    }
    tasksById.set(task.taskId, task);
    return task;
  };

  const buildGroup = (groupId: string): TaskGroup<unknown> => {
    const existing = groupsById.get(groupId);
    if (existing !== undefined) {
      throw new TypeError('Serialized DAG contains duplicate task group ID "' + groupId + '".');
    }
    const groupDefinition = groupDefinitionsById.get(groupId);
    if (groupDefinition === undefined) {
      throw new TypeError('Serialized DAG references missing task group "' + groupId + '".');
    }
    const localGroupId = groupDefinition.localGroupId ?? (groupDefinition.parentGroupId === null
      ? groupDefinition.groupId
      : groupDefinition.groupId.slice(groupDefinition.parentGroupId.length + 1));
    const loopGateTaskId = groupDefinition.loop?.gateTaskId ?? null;
    const group = new TaskGroup(
      localGroupId,
      () => {
        const children: (Task<unknown> | TaskGroup<unknown>)[] = [];
        for (const taskId of groupDefinition.taskIds) {
          if (taskId === loopGateTaskId) {
            continue;
          }
          const taskDefinition = definitionsById.get(taskId);
          if (taskDefinition === undefined) {
            throw new TypeError('Serialized task group references missing task "' + taskId + '".');
          }
          children.push(createTask(taskDefinition));
        }
        for (const childGroupId of groupDefinition.childGroupIds) {
          children.push(buildGroup(childGroupId));
        }
        return children;
      },
      {
        ...(groupDefinition.prefixGroupId === undefined
          ? {}
          : { prefixGroupId: groupDefinition.prefixGroupId }),
        tooltip: groupDefinition.tooltip,
        uiColor: groupDefinition.uiColor,
        uiFgColor: groupDefinition.uiFgColor,
        displayName: groupDefinition.displayName,
      },
    );
    if (group.groupId !== groupId || group.parentGroupId !== groupDefinition.parentGroupId) {
      throw new TypeError(`Serialized task group "${groupId}" has inconsistent group IDs.`);
    }
    groupsById.set(groupId, group);
    return group;
  };

  const rootTasks: Task<unknown>[] = [];
  for (const taskDefinition of definition.tasks) {
    if (taskDefinition.groupPath === null && taskDefinition.loopGate !== true) {
      rootTasks.push(createTask(taskDefinition));
    }
  }
  const rootGroups: TaskGroup<unknown>[] = [];
  for (const groupDefinition of definition.taskGroups) {
    if (groupDefinition.parentGroupId === null) {
      rootGroups.push(buildGroup(groupDefinition.groupId));
    }
  }

  const deferredLoopDependencies: { task: Task<unknown>; taskIds: readonly string[] }[] = [];
  for (const taskDefinition of definition.tasks) {
    if (taskDefinition.loopGate === true) {
      continue;
    }
    const task = tasksById.get(taskDefinition.taskId);
    if (task === undefined) {
      throw new TypeError('Serialized DAG task "' + taskDefinition.taskId + '" was not constructed.');
    }
    const loopGateIds = taskDefinition.upstreamTaskIds.filter((taskId) => definitionsById.get(taskId)?.loopGate === true);
    if (loopGateIds.length > 0) {
      deferredLoopDependencies.push({ task, taskIds: loopGateIds });
    }
    const upstreamTasks = taskDefinition.upstreamTaskIds.filter((taskId) => !loopGateIds.includes(taskId)).map((taskId) => {
      const upstream = tasksById.get(taskId);
      if (upstream === undefined) {
        throw new TypeError(
          'Serialized task "' + taskDefinition.taskId + '" depends on missing task "' + taskId + '".',
        );
      }
      return upstream;
    });
    if (upstreamTasks.length > 0) {
      task.dependsOn(...upstreamTasks);
    }
    const setupIds = taskDefinition.teardownSetupTaskIds ?? [];
    if (taskDefinition.teardown === true && setupIds.length > 0) {
      const setups = setupIds.map((taskId) => {
        const setup = tasksById.get(taskId);
        if (setup === undefined) {
          throw new TypeError(
            'Serialized teardown task "' + task.taskId + '" references missing setup "' + taskId + '".',
          );
        }
        return setup;
      });
      task.asTeardown({
        setups,
        ...(taskDefinition.onFailureFailDagRun === undefined
          ? {}
          : { onFailureFailDagRun: taskDefinition.onFailureFailDagRun }),
      });
    }
  }

  for (const groupDefinition of definition.taskGroups) {
    if (groupDefinition.loop === null) {
      continue;
    }
    const group = groupsById.get(groupDefinition.groupId);
    if (group === undefined) {
      throw new TypeError('Serialized loop references missing task group "' + groupDefinition.groupId + '".');
    }
    group.loop({
      maxIterations: groupDefinition.loop.maxIterations,
      ...(groupDefinition.loop.untilName === null
        ? {}
        : { until: createLoopUntil(groupDefinition.loop.untilName) }),
    });
    const gate = group.loopGateTask;
    if (gate === null || gate.taskId !== groupDefinition.loop.gateTaskId) {
      throw new TypeError('Serialized task group loop "' + groupDefinition.groupId + '" has an invalid gate task.');
    }
    if (tasksById.has(gate.taskId)) {
      throw new TypeError('Serialized DAG contains duplicate loop gate task ID "' + gate.taskId + '".');
    }
    tasksById.set(gate.taskId, gate);
  }

  for (const { task, taskIds } of deferredLoopDependencies) {
    for (const taskId of taskIds) {
      const gate = tasksById.get(taskId);
      if (gate === undefined) {
        throw new TypeError(`Serialized task "${task.taskId}" depends on missing loop gate "${taskId}".`);
      }
      task.dependsOn(gate);
    }
  }

  for (const groupDefinition of definition.taskGroups) {
    if (groupDefinition.mappingInputs === undefined) continue;
    const group = groupsById.get(groupDefinition.groupId);
    if (group === undefined) throw new TypeError('Serialized mapped group is missing.');
    const mappingTask = new Task('__group_mapping', noUserCodeTask, {}, {
      registerInTaskGroup: false,
      mappingInputDefinitions: groupDefinition.mappingInputs,
    });
    mappingTask.resolveSerializedMappingInputs(tasksById);
    group.configureMapping(mappingTask, groupDefinition.mappingInputNames ?? groupDefinition.mappingInputs.flatMap(
      (input) => input.kind === 'argument' ? [input.parameter] : [],
    ));
  }

  restoreEdgeInfo(definition.edgeInfo ?? {}, tasksById, groupsById);

  const schedule = deserializeSchedule(definition);
  const deadline = (definition.deadline ?? []).map((alert) => new DeadlineAlert({
    name: alert.name,
    reference: alert.reference,
    intervalMs: alert.intervalMs,
    callback: alert.callbackKind === 'sync'
      ? new SyncCallback(noUserCodeDeadlineCallback, {
          ...(alert.kwargs === undefined ? {} : { kwargs: alert.kwargs }),
          ...(alert.executor === undefined ? {} : { executor: alert.executor }),
        })
      : new AsyncCallback(noUserCodeDeadlineCallback, {
          ...(alert.kwargs === undefined ? {} : { kwargs: alert.kwargs }),
          ...(alert.queue === undefined ? {} : { queue: alert.queue }),
        }),
  }));
  const dag = new Dag({
    dagId: definition.dagId,
    description: definition.description,
    ...(definition.dagDisplayName === undefined ? {} : { dagDisplayName: definition.dagDisplayName }),
    ...(definition.teamName === undefined ? {} : { teamName: definition.teamName }),
    ...(definition.owners === undefined ? {} : { owner: definition.owners }),
    ...(definition.ownerLinks === undefined ? {} : { ownerLinks: definition.ownerLinks }),
    ...(definition.docMd === undefined ? {} : { docMd: definition.docMd }),
    ...(definition.dagRunTimeoutMs === undefined ? {} : { dagRunTimeoutMs: definition.dagRunTimeoutMs }),
    ...(deadline.length === 0 ? {} : { deadline }),
    ...(definition.isPausedUponCreation === undefined ? {} : { isPausedUponCreation: definition.isPausedUponCreation }),
    ...(definition.renderTemplateAsNativeObj === undefined
      ? {}
      : { renderTemplateAsNativeObj: definition.renderTemplateAsNativeObj }),
    ...(definition.templateSearchPath === undefined ? {} : { templateSearchPath: definition.templateSearchPath }),
    ...(definition.defaultArgs === undefined ? {} : { defaultArgs: restoreDefaultDates(definition.defaultArgs) }),
    tags: definition.tags,
    schedule,
    ...(definition.startDate === null ? {} : { startDate: new Date(definition.startDate) }),
    ...(definition.endDate === null ? {} : { endDate: new Date(definition.endDate) }),
    catchup: definition.catchup,
    ...(definition.failFast === undefined ? {} : { failFast: definition.failFast }),
    timezone: definition.timezone,
    maxActiveRuns: definition.maxActiveRuns,
    maxActiveTasks: definition.maxActiveTasks,
    ...(definition.maxConsecutiveFailedDagRuns === undefined
      ? {}
      : { maxConsecutiveFailedDagRuns: definition.maxConsecutiveFailedDagRuns }),
    ...(definition.assetScheduleDefinition === null ? {} : { batchAssetEvents: definition.batchAssetEvents }),
    disableBundleVersioning: definition.disableBundleVersioning ?? false,
    rerunWithLatestVersion: definition.rerunWithLatestVersion,
    ...(definition.allowedRunTypes === undefined ? {} : { allowedRunTypes: definition.allowedRunTypes }),
    params: toParamsInput(definition.params),
    ...(definition.hasOnSuccessCallback === true
      ? { onSuccessCallback: noUserCodeCallback }
      : {}),
    ...(definition.hasOnFailureCallback === true
      ? { onFailureCallback: noUserCodeCallback }
      : {}),
    tasks: [...rootTasks, ...rootGroups],
  });
  if (source !== undefined) {
    registerDagSourceDescriptor(dag, source);
  }
  return dag;
}

function restoreEdgeInfo(
  edgeInfo: NonNullable<DAGDefinition['edgeInfo']>,
  tasksById: ReadonlyMap<string, Task<unknown>>,
  groupsById: ReadonlyMap<string, TaskGroup<unknown>>,
): void {
  const groupsByDownstreamJoinId = new Map(
    [...groupsById.values()].map((group) => [group.downstreamJoinId, group] as const),
  );
  const groupsByUpstreamJoinId = new Map(
    [...groupsById.values()].map((group) => [group.upstreamJoinId, group] as const),
  );

  for (const [upstreamId, downstreamEdges] of Object.entries(edgeInfo)) {
    if (downstreamEdges === null || typeof downstreamEdges !== 'object' || Array.isArray(downstreamEdges)) {
      throw new TypeError(`Serialized DAG edge info for "${upstreamId}" must be an object.`);
    }
    const upstream = tasksById.get(upstreamId) ?? groupsByDownstreamJoinId.get(upstreamId);
    if (upstream === undefined) {
      throw new TypeError(`Serialized DAG edge info references unknown upstream node "${upstreamId}".`);
    }
    for (const [downstreamId, info] of Object.entries(downstreamEdges)) {
      if (info === null || typeof info !== 'object' || Array.isArray(info)) {
        throw new TypeError(`Serialized DAG edge info for "${upstreamId}" → "${downstreamId}" must be an object.`);
      }
      const label = info.label;
      if (label === null || label === undefined) {
        continue;
      }
      if (typeof label !== 'string') {
        throw new TypeError(`Serialized DAG edge label for "${upstreamId}" → "${downstreamId}" must be a string.`);
      }
      const downstream = tasksById.get(downstreamId) ?? groupsByUpstreamJoinId.get(downstreamId);
      if (downstream === undefined) {
        throw new TypeError(`Serialized DAG edge info references unknown downstream node "${downstreamId}".`);
      }
      upstream.before(Label.of(label).on(downstream));
    }
  }
}

function deserializeSchedule(definition: DAGDefinition): DAGSchedule {
  const assets = definition.assetScheduleDefinition === null
    ? null
    : deserializeAssetSchedule(definition.assetScheduleDefinition);
  const timetable = deserializeTimetable(definition.timetableDefinition, definition.assetScheduleDefinition);
  if (definition.assetTimeMode !== undefined && definition.assetTimeMode !== null) {
    if (assets === null || timetable === null) {
      throw new TypeError('Serialized asset/time schedule requires both an asset schedule and a timetable.');
    }
    return new AssetTimeSchedule(definition.assetTimeMode, { assets, timetable });
  }
  if (timetable instanceof PartitionedAssetTimetable) {
    return timetable;
  }
  if (assets !== null) {
    return assets;
  }
  if (timetable !== null) {
    return timetable;
  }
  if (definition.schedule !== null) {
    return definition.schedule;
  }
  return null;
}

function restoreDefaultDates(
  defaults: Readonly<Record<string, unknown>> | null,
): Readonly<Record<string, unknown>> | null {
  if (defaults === null) return null;
  const restored = { ...defaults };
  for (const key of ['startDate', 'endDate']) {
    if (typeof restored[key] === 'string') restored[key] = new Date(restored[key]);
  }
  return restored;
}

function toParamsInput(definitions: ParamsDefinition): ParamsInput {
  return Object.fromEntries(Object.entries(definitions).map(([name, definition]) => [
    name,
    new Param(definition.defaultValue, definition.schema),
  ]));
}

function createLoopUntil(name: string): (context: TaskLoopContext) => LoopDecision {
  const callback = (): never => {
    throw new Error('Serialized TaskGroup loop gates must run from their pinned DAG bundle.');
  };
  Object.defineProperty(callback, 'name', { configurable: true, value: name });
  return callback as (context: TaskLoopContext) => LoopDecision;
}

function noUserCodeTask(_context: TaskContext, _arguments: Readonly<Record<string, unknown>>): never {
  throw new Error('Serialized DAG tasks must run from their pinned DAG bundle.');
}

function noUserCodeCallback(_context: TaskContext): never {
  throw new Error('Serialized DAG callbacks must run from their pinned DAG bundle.');
}

function noUserCodeDeadlineCallback(): never {
  throw new Error('Serialized deadline callbacks must run from their pinned DAG bundle.');
}

export function normalizeLegacyDagDefinition(definition: DAGDefinition): DAGDefinition {
  const tasks = definition.tasks.map((task) => ({ ...task, owner: task.owner ?? 'airflow' }));
  const owners = definition.owners ?? (tasks.length === 0 ? undefined : [...new Set(
    tasks.flatMap((task) => task.owner.split(',')).map((owner) => owner.trim()).filter((owner) => owner.length > 0),
  )]);
  return {
    ...definition,
    disableBundleVersioning: definition.disableBundleVersioning ?? false,
    ...(owners === undefined ? {} : { owners }),
    tags: [...new Set(definition.tags)],
    tasks,
  };
}
