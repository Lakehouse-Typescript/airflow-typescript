import type { DAGDefinition } from './dag.js';
import { createTaskInstanceId } from './task-instance-id.js';
import type { TaskInstanceClearTarget } from './storage/metadata-store.js';
import type { TaskInstance } from './types.js';

const graphs = new WeakMap<DAGDefinition, ReadonlyMap<string, readonly string[]>>();

export function clearDownstream(definition: DAGDefinition): ReadonlyMap<string, readonly string[]> {
  let downstream = graphs.get(definition);
  if (downstream === undefined) {
    const children = new Map(definition.tasks.map((task) => [task.taskId, [] as string[]]));
    for (const task of definition.tasks) {
      for (const upstream of task.upstreamTaskIds) children.get(upstream)?.push(task.taskId);
    }
    downstream = children;
    graphs.set(definition, downstream);
  }
  return downstream;
}

export function getSetupTeardownTaskIdsForRoots(
  definition: DAGDefinition,
  rootTaskIds: readonly string[],
): ReadonlySet<string> {
  const taskById = new Map(definition.tasks.map((task) => [task.taskId, task]));
  const downstream = clearDownstream(definition);
  const related = new Set<string>();
  for (const rootId of rootTaskIds) {
    const root = taskById.get(rootId);
    if (root === undefined) continue;
    const setups = new Set(root.upstreamSetupTaskIds ?? root.upstreamTaskIds.filter((id) => taskById.get(id)?.setup));
    if (root.setup) setups.add(rootId);
    if (root.teardown) {
      for (const id of root.teardownSetupTaskIds ?? root.upstreamTaskIds.filter((id) => taskById.get(id)?.setup)) {
        setups.add(id);
      }
    }
    for (const id of setups) related.add(id);
    const visited = new Set([rootId]);
    const pending = [rootId];
    while (pending.length > 0) {
      for (const childId of downstream.get(pending.pop()!) ?? []) {
        if (!visited.has(childId)) {
          visited.add(childId);
          pending.push(childId);
        }
        const child = taskById.get(childId);
        if (!child?.teardown) continue;
        const childSetups = child.teardownSetupTaskIds ?? child.upstreamTaskIds.filter((id) => taskById.get(id)?.setup);
        if (childSetups.some((id) => setups.has(id))) related.add(childId);
      }
    }
  }
  return related;
}

export function createTaskInstanceClearTarget(
  instance: TaskInstance,
  definition: DAGDefinition,
  runOnLatestVersion?: boolean,
): TaskInstanceClearTarget {
  const task = definition.tasks.find((candidate) => candidate.taskId === instance.taskId);
  const loop = task?.loopGroupId == null ? undefined
    : definition.taskGroups.find((group) => group.groupId === task.loopGroupId && group.loop !== null);
  return {
    dagId: instance.dagId,
    runId: instance.runId,
    taskId: instance.taskId,
    mapIndex: instance.mapIndex,
    regionId: instance.regionId ?? null,
    regionIndex: instance.regionIndex ?? null,
    ...(loop === undefined ? {} : {
      loopGroupId: loop.groupId,
      loopGateTaskId: loop.loop!.gateTaskId,
      loopTaskIds: definition.tasks.filter((task) => task.loopGroupId === loop.groupId).map((task) => task.taskId),
    }),
    maxTries: (task?.retries ?? 0) + 1,
    expectedTryNumber: instance.tryNumber,
    expectedState: instance.state,
    ...(runOnLatestVersion === undefined ? {} : { runOnLatestVersion }),
  };
}

export function clearTaskInstanceKey(instance: Pick<TaskInstanceClearTarget, 'dagId' | 'runId' | 'taskId' | 'mapIndex' | 'regionId' | 'regionIndex'>): string {
  return JSON.stringify([instance.dagId, instance.runId, instance.taskId, instance.mapIndex,
    instance.regionId ?? null, instance.regionIndex ?? null]);
}


export interface TaskClearSelectionOptions {
  readonly taskIds: Set<string>;
  readonly mapIndexes: Map<string, Set<number> | null>;
  readonly onlyFailed: boolean;
  readonly onlyRunning: boolean;
  readonly includeUpstream: boolean;
  readonly includeDownstream: boolean;
  readonly explicitInstances?: boolean;
  readonly directInstances?: readonly TaskInstance[];
  readonly wholeExpansionInstances?: readonly TaskInstance[];
}

export function selectTaskInstancesForClear(
  definition: DAGDefinition, allInstances: readonly TaskInstance[], options: TaskClearSelectionOptions,
): readonly TaskInstance[] {
  const { onlyFailed } = options;
  const taskIds = new Set(options.taskIds);
  const mapIndexes = new Map([...options.mapIndexes].map(([id, indexes]) => [id, indexes === null ? null : new Set(indexes)]));
  const directInstances = options.directInstances ?? [];
  const wholeExpansionInstances = options.wholeExpansionInstances ?? [];
  const definitions = definition.tasks;
  const downstream = clearDownstream(definition);
  const includeTask = (taskId: string, mapIndex: number | null): void => {
    taskIds.add(taskId);
    if (!mapIndexes.has(taskId)) mapIndexes.set(taskId, mapIndex === null ? null : new Set([mapIndex]));
    else if (mapIndexes.get(taskId) === null || mapIndex === null) mapIndexes.set(taskId, null);
    else mapIndexes.get(taskId)?.add(mapIndex);
  };
  const requestedTaskIds = new Set(taskIds);
  const setupTeardownRelatedTaskIds = new Set<string>();
  const setupTeardownRelatedScopes = new Map<string, Set<string>>();
  const rootInstances = allInstances.filter((instance) => {
    if (!requestedTaskIds.has(instance.taskId)) {
      return false;
    }
    const indexes = mapIndexes.get(instance.taskId);
    if (indexes !== null && indexes !== undefined && !indexes.has(instance.mapIndex)) {
      return false;
    }
    if (onlyFailed) {
      return instance.state === 'failed' || instance.state === 'upstream_failed';
    }
    return options.onlyRunning !== true || instance.state === 'running';
  });
  for (const rootInstance of rootInstances) {
    const rootTask = definitions.find((task) => task.taskId === rootInstance.taskId);
    if (rootTask === undefined) {
      continue;
    }
    for (const relatedTaskId of getSetupTeardownTaskIdsForRoots(definition, [rootTask.taskId])) {
      if (relatedTaskId === rootTask.taskId) {
        continue;
      }
      const relatedTask = definitions.find((task) => task.taskId === relatedTaskId);
      if (relatedTask === undefined) {
        continue;
      }
      const mapped = relatedTask.mappingInputs.length > 0 || relatedTask.mappedGroupId != null;
      if (relatedTask.mappedGroupId != null && relatedTask.mappedGroupId !== rootTask.mappedGroupId) {
        const scopes = setupTeardownRelatedScopes.get(relatedTaskId) ?? new Set<string>();
        for (const candidate of allInstances) {
          if (candidate.taskId === relatedTaskId && candidate.runId === rootInstance.runId) {
            scopes.add(taskInstanceClearScopeKey(candidate));
          }
        }
        setupTeardownRelatedScopes.set(relatedTaskId, scopes);
        setupTeardownRelatedTaskIds.add(relatedTaskId);
        includeTask(relatedTaskId, null);
        continue;
      }
      const sameLoop = rootTask.loopGroupId != null && rootTask.loopGroupId === relatedTask.loopGroupId;
      const relatedInstanceScope = {
        runId: rootInstance.runId,
        taskId: relatedTaskId,
        mapIndex: mapped ? rootInstance.mapIndex : -1,
        regionId: sameLoop ? rootInstance.regionId ?? null : null,
        regionIndex: sameLoop ? rootInstance.regionIndex ?? null : null,
      };
      const relatedScopeKey = taskInstanceClearScopeKey(relatedInstanceScope);
      const scopes = setupTeardownRelatedScopes.get(relatedTaskId) ?? new Set<string>();
      scopes.add(relatedScopeKey);
      setupTeardownRelatedScopes.set(relatedTaskId, scopes);
      setupTeardownRelatedTaskIds.add(relatedTaskId);
      includeTask(relatedTaskId, mapped ? rootInstance.mapIndex : null);
    }
  }
  for (const direction of ['upstream', 'downstream'] as const) {
    if (direction === 'upstream' ? options.includeUpstream !== true : options.includeDownstream !== true) {
      continue;
    }
    const pendingTaskIds = [...requestedTaskIds];
    const visitedTaskIds = new Set<string>();
    while (pendingTaskIds.length > 0) {
      const taskId = pendingTaskIds.pop();
      if (taskId === undefined || visitedTaskIds.has(taskId)) continue;
      visitedTaskIds.add(taskId);
      const task = definitions.find((candidate) => candidate.taskId === taskId);
      if (task === undefined) continue;
      const relatedTaskIds = direction === 'upstream' ? task.upstreamTaskIds : downstream.get(taskId) ?? [];
      for (const relatedTaskId of relatedTaskIds) {
        includeTask(relatedTaskId, null);
        pendingTaskIds.push(relatedTaskId);
      }
    }
  }

  return allInstances.filter((instance) => {
    if (!taskIds.has(instance.taskId)) {
      return false;
    }
    const setupTeardownRelated = setupTeardownRelatedScopes
      .get(instance.taskId)?.has(taskInstanceClearScopeKey(instance)) ?? false;
    if (
      setupTeardownRelatedTaskIds.has(instance.taskId) &&
      !requestedTaskIds.has(instance.taskId) &&
      !setupTeardownRelated
    ) {
      return false;
    }
    if (options.explicitInstances === true) {
      const direct = directInstances.some((candidate) => createTaskInstanceId(candidate) === createTaskInstanceId(instance));
      const wholeExpansion = wholeExpansionInstances.some((candidate) =>
        candidate.dagId === instance.dagId && candidate.runId === instance.runId &&
        candidate.taskId === instance.taskId && candidate.regionId === instance.regionId &&
        candidate.regionIndex === instance.regionIndex);
      const dependency = setupTeardownRelated || (
        !directInstances.some((candidate) => candidate.taskId === instance.taskId) &&
        (options.includeUpstream === true || options.includeDownstream === true) &&
        [...taskIds].includes(instance.taskId) &&
        directInstances.some((candidate) => candidate.runId === instance.runId && (
          candidate.regionId == null || instance.regionId == null ||
          (candidate.regionId === instance.regionId && candidate.regionIndex === instance.regionIndex)
        ))
      );
      if (!direct && !wholeExpansion && !dependency) {
        return false;
      }
    }
    const indexes = mapIndexes.get(instance.taskId);
    if (indexes !== null && indexes !== undefined && !indexes.has(instance.mapIndex)) {
      return false;
    }
    if (onlyFailed && !setupTeardownRelated) {
      return instance.state === 'failed' || instance.state === 'upstream_failed';
    }
    if (options.onlyRunning === true && !setupTeardownRelated) {
      return instance.state === 'running';
    }
    return true;
  });
}

function taskInstanceClearScopeKey(
  instance: Pick<TaskInstance, 'runId' | 'taskId' | 'mapIndex' | 'regionId' | 'regionIndex'>,
): string {
  return [instance.runId, instance.taskId, instance.mapIndex, instance.regionId ?? '', instance.regionIndex ?? ''].join('\u0000');
}
