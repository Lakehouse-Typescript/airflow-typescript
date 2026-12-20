import { getDagRunDefinitionVersionId } from './dag-run-types.js';
import { isLoopDecision } from './loops.js';
import { getPastTaskDependency } from './past-dependency.js';
import { getTeardownScopeTaskIdsByTaskId } from './setup-teardown.js';
import { taskConcurrencyUsage } from './task-concurrency.js';
import { evaluateTriggerRule, isTerminalTaskState } from './trigger-rules.js';
import type { DAGDefinition, TaskDefinition } from './dag.js';
import type { DagDefinitionRecord, DagRunRecord, MetadataStore, PoolRecord, TaskLoopTrajectoryRecord } from './storage/metadata-store.js';
import type { XComRecord } from './storage/schema.js';
import type { TaskInstance, TaskState } from './types.js';

export interface TaskInstanceDependency {
  readonly name: string;
  readonly reason: string;
}

export async function getTaskInstanceDependencies(
  store: MetadataStore, dag: DagDefinitionRecord, run: DagRunRecord, instance: TaskInstance,
): Promise<readonly TaskInstanceDependency[]> {
  if (instance.state !== 'none' && instance.state !== 'scheduled') return [];
  const [versionedRun] = await store.attachDagRunVersions([run]);
  if (versionedRun === undefined) throw new Error('DAG run version attachment returned no record.');
  const taskVersion = versionedRun.dagVersions?.find((version) => version.id === instance.dagVersionId);
  const runVersion = versionedRun.dagVersions?.find(
    (version) => version.id === getDagRunDefinitionVersionId(versionedRun.dagRun),
  );
  const definition = taskVersion?.versionData ?? runVersion?.versionData ?? dag.definition;
  const task = definition.tasks.find((candidate) => candidate.taskId === instance.taskId);
  if (task === undefined) return [];
  const { dagId, runId, taskId } = instance;
  const [instances, trajectories, xcoms, pool, active, teamName] = await Promise.all([
    store.listTaskInstances(dagId, runId), store.listTaskLoopTrajectories(dagId, runId),
    store.listXComRecords(dagId, runId), store.getPoolRecord(instance.pool),
    task.maxActiveTisPerDag != null || task.maxActiveTisPerDagRun != null
      ? store.listActiveTaskInstancesForTask(dagId, taskId) : Promise.resolve([]),
    store.getDagTeamName(dagId),
  ]);
  const dependencies = collectTaskInstanceDependencies(
    instance, task, definition, versionedRun.dagRun, instances, trajectories, xcoms, pool, active, teamName,
  );
  const pastReason = await getPastTaskDependency(store, versionedRun.dagRun, definition.catchup, task,
    definition.tasks.filter((candidate) => candidate.upstreamTaskIds.includes(taskId)).map((candidate) => candidate.taskId));
  return pastReason === null ? dependencies : [
    ...dependencies, { name: 'Previous Dagrun State', reason: pastReason },
  ].sort((left, right) => left.name.localeCompare(right.name));
}

interface UpstreamTaskStates {
  readonly upstreamStates: readonly TaskState[];
  readonly upstreamSetupStates: readonly TaskState[];
  readonly setupScopeStates: readonly TaskState[];
  readonly teardownScopeStates: readonly TaskState[];
  readonly details: readonly string[];
}

interface LoopRegionSnapshot {
  readonly regionId: string;
  readonly regionIndex: number;
  readonly trajectory: number;
}

function collectTaskInstanceDependencies(
  instance: TaskInstance,
  task: TaskDefinition,
  definition: DAGDefinition,
  dagRun: DagRunRecord['dagRun'],
  taskInstances: readonly TaskInstance[],
  loopTrajectories: readonly TaskLoopTrajectoryRecord[],
  xcoms: readonly XComRecord[],
  pool: PoolRecord | null,
  activeTaskInstances: readonly TaskInstance[],
  teamName: string | null,
): readonly TaskInstanceDependency[] {
  const dependencies: TaskInstanceDependency[] = [];
  const taskUsage = taskConcurrencyUsage(instance, activeTaskInstances);
  if (task.maxActiveTisPerDag != null && taskUsage.acrossRuns >= task.maxActiveTisPerDag) {
    dependencies.push({ name: 'Task Concurrency', reason: 'The max task concurrency has been reached.' });
  } else if (task.maxActiveTisPerDagRun != null && taskUsage.inRun >= task.maxActiveTisPerDagRun) {
    dependencies.push({ name: 'Task Concurrency', reason: 'The max task concurrency per run has been reached.' });
  }
  if (dagRun.state !== 'running') {
    dependencies.push({
      name: 'Dagrun Running',
      reason: `Task instance's dagrun was not in the 'running' state but in the state '${dagRun.state}'.`,
    });
  }

  const activeTaskCount = taskInstances.filter((candidate) =>
    candidate.state === 'queued' || candidate.state === 'running',
  ).length;
  if (activeTaskCount >= definition.maxActiveTasks) {
    dependencies.push({
      name: 'Task Instance Slots Available',
      reason: `The maximum number of running tasks (${definition.maxActiveTasks}) for this task's DAG '${dagRun.dagId}' has been reached.`,
    });
  }

  if (pool === null) {
    dependencies.push({
      name: 'Pool Slots Available',
      reason: `Tasks using non-existent pool '${instance.pool}' will not be scheduled`,
    });
  } else if (pool.teamName != null && pool.teamName !== teamName) {
    dependencies.push({
      name: 'Pool Team',
      reason: `Pool '${instance.pool}' belongs to team '${pool.teamName}' and is unavailable to this DAG.`,
    });
  } else if (pool.slots !== -1) {
    const availableSlots = pool.openSlots;
    if (availableSlots < instance.poolSlots) {
      dependencies.push({
        name: 'Pool Slots Available',
        reason: `Not scheduling since there are ${availableSlots} open slots in pool ${instance.pool} and require ${instance.poolSlots} pool slots`,
      });
    }
  }

  const upstream = collectUpstreamTaskStates(
    instance,
    task,
    definition,
    taskInstances,
    loopTrajectories,
    xcoms,
  );
  const directTriggerDecision = evaluateTriggerRule(
    task.triggerRule,
    upstream.upstreamStates,
    upstream.upstreamSetupStates,
  );
  const setupDecision = !task.teardown && upstream.setupScopeStates.length > 0
    ? evaluateTriggerRule('all_success', upstream.setupScopeStates, [])
    : 'ready';
  const teardownWaiting = task.teardown && directTriggerDecision === 'ready' &&
    upstream.teardownScopeStates.some((state) => !isTerminalTaskState(state));
  const triggerDecision = setupDecision !== 'ready' ? setupDecision : teardownWaiting ? 'waiting' : directTriggerDecision;
  if (triggerDecision !== 'ready') {
    const stateDetails = upstream.details.length === 0 ? '' : ` Upstream states: ${upstream.details.join('; ')}.`;
    dependencies.push({
      name: 'Trigger Rule',
      reason: teardownWaiting
        ? `A task in the teardown scope is still running or pending.${stateDetails}`
        : setupDecision === 'ready'
        ? `The ${task.triggerRule} trigger rule is ${triggerDecision}.${stateDetails}`
        : `A setup task in scope is ${triggerDecision}.${stateDetails}`,
    });
  }

  return dependencies.sort((left, right) => left.name.localeCompare(right.name));
}

function collectUpstreamTaskStates(
  instance: TaskInstance,
  task: TaskDefinition,
  definition: DAGDefinition,
  taskInstances: readonly TaskInstance[],
  loopTrajectories: readonly TaskLoopTrajectoryRecord[],
  xcoms: readonly XComRecord[],
): UpstreamTaskStates {
  const taskById = new Map(definition.tasks.map((candidate) => [candidate.taskId, candidate] as const));
  const upstreamStates: TaskState[] = [];
  const upstreamSetupStates: TaskState[] = [];
  const setupScopeStates: TaskState[] = [];
  const details: string[] = [];
  const currentLoopGroupId = task.loopGroupId ?? null;

  const statesByTaskId = new Map<string, readonly TaskState[]>();
  const getStates = (upstreamTaskId: string, forScope = false): readonly TaskState[] => {
    const cacheKey = `${forScope ? 'scope' : 'direct'}:${upstreamTaskId}`;
    const cached = statesByTaskId.get(cacheKey);
    if (cached !== undefined) {
      return cached;
    }
    const upstreamTask = taskById.get(upstreamTaskId);
    const upstreamLoopGroupId = upstreamTask?.loopGroupId ?? null;
    let selectedInstances = taskInstances.filter((candidate) => candidate.taskId === upstreamTaskId);
    if (task.mappedGroupId != null && upstreamTask?.mappedGroupId === task.mappedGroupId) {
      selectedInstances = selectedInstances.filter((candidate) => candidate.mapIndex === instance.mapIndex);
    } else if (upstreamLoopGroupId !== null && upstreamLoopGroupId === currentLoopGroupId && instance.regionId != null) {
      selectedInstances = selectedInstances.filter((candidate) =>
        candidate.regionId === instance.regionId && candidate.regionIndex === instance.regionIndex,
      );
    } else if (upstreamLoopGroupId !== null && upstreamTask?.loopGate === true) {
      const loopGroup = definition.taskGroups.find((group) =>
        group.groupId === upstreamLoopGroupId && group.loop !== null,
      );
      const latestRegion = getLoopRegions(
        upstreamLoopGroupId,
        definition,
        taskInstances,
        loopTrajectories,
      ).at(-1);
      const loopComplete = loopGroup === undefined
        ? false
        : isTaskLoopComplete(
            upstreamLoopGroupId,
            loopGroup.loop!,
            definition,
            latestRegion,
            taskInstances,
            xcoms,
          );
      if (latestRegion === undefined || (!loopComplete && task.triggerRule !== 'always')) {
        selectedInstances = [];
      } else {
        selectedInstances = selectedInstances.filter((candidate) =>
          candidate.regionId === latestRegion.regionId && candidate.regionIndex === latestRegion.regionIndex,
        );
      }
    } else if (upstreamLoopGroupId !== null && upstreamLoopGroupId !== currentLoopGroupId) {
      const loopGroup = definition.taskGroups.find((group) =>
        group.groupId === upstreamLoopGroupId && group.loop !== null,
      );
      const latestRegion = forScope && loopGroup !== undefined
        ? getLoopRegions(upstreamLoopGroupId, definition, taskInstances, loopTrajectories).at(-1)
        : undefined;
      if (latestRegion === undefined || loopGroup === undefined ||
          !isTaskLoopComplete(upstreamLoopGroupId, loopGroup.loop!, definition, latestRegion, taskInstances, xcoms)) {
        selectedInstances = [];
      }
    } else {
      selectedInstances = selectedInstances.filter((candidate) => candidate.regionId == null);
    }

    const states: readonly TaskState[] = selectedInstances.length === 0
      ? ['none']
      : selectedInstances.map((candidate) => candidate.state);
    statesByTaskId.set(cacheKey, states);
    return states;
  };

  for (const upstreamTaskId of task.upstreamTaskIds) {
    const upstreamTask = taskById.get(upstreamTaskId);
    const states = getStates(upstreamTaskId);
    upstreamStates.push(...states);
    const setupIsDirectlyAssociated = task.teardownSetupTaskIds === undefined
      ? upstreamTask?.setup === true
      : task.teardownSetupTaskIds.includes(upstreamTaskId);
    if (setupIsDirectlyAssociated || (!task.teardown && upstreamTask?.setup === true)) {
      upstreamSetupStates.push(...states);
    }
    details.push(`${upstreamTaskId}=[${states.join(', ')}]`);
  }

  const setupTaskIds = task.upstreamSetupTaskIds ?? task.upstreamTaskIds.filter((upstreamTaskId) =>
    taskById.get(upstreamTaskId)?.setup === true,
  );
  for (const setupTaskId of setupTaskIds) {
    const states = getStates(setupTaskId, true);
    setupScopeStates.push(...states);
    if (task.teardown && (!task.upstreamTaskIds.includes(setupTaskId) ||
        !task.teardownSetupTaskIds?.includes(setupTaskId))) {
      upstreamSetupStates.push(...states);
    }
    if (!task.upstreamTaskIds.includes(setupTaskId)) {
      details.push(`${setupTaskId}=[${states.join(', ')}]`);
    }
  }

  const teardownScopeStates: TaskState[] = [];
  if (task.teardown) {
    const scopeIds = getTeardownScopeTaskIdsByTaskId(definition.tasks, task.taskId).get(task.taskId) ?? [];
    for (const id of scopeIds) {
      const states = getStates(id, true);
      teardownScopeStates.push(...states);
      details.push(`${id}=[${states.join(', ')}]`);
    }
  }
  return { upstreamStates, upstreamSetupStates, setupScopeStates, teardownScopeStates, details };
}

function getLoopRegions(
  groupId: string,
  definition: DAGDefinition,
  taskInstances: readonly TaskInstance[],
  loopTrajectories: readonly TaskLoopTrajectoryRecord[],
): readonly LoopRegionSnapshot[] {
  const loopTaskIds = new Set(definition.tasks
    .filter((task) => task.loopGroupId === groupId)
    .map((task) => task.taskId));
  const trajectoryByRegionId = new Map(loopTrajectories
    .filter((trajectory) => trajectory.groupId === groupId)
    .map((trajectory) => [trajectory.regionId, trajectory.trajectory] as const));
  const regionsByCoordinate = new Map<string, LoopRegionSnapshot>();
  for (const candidate of taskInstances) {
    if (!loopTaskIds.has(candidate.taskId) || candidate.regionId == null || candidate.regionIndex == null) {
      continue;
    }
    const key = `${candidate.regionId}\u0000${candidate.regionIndex}`;
    regionsByCoordinate.set(key, {
      regionId: candidate.regionId,
      regionIndex: candidate.regionIndex,
      trajectory: trajectoryByRegionId.get(candidate.regionId) ?? 1,
    });
  }
  if (regionsByCoordinate.size === 0) {
    const initialTrajectory = loopTrajectories
      .filter((trajectory) => trajectory.groupId === groupId && trajectory.supersededAt === null && trajectory.resumesFromIndex === null)
      .sort((left, right) => left.trajectory - right.trajectory)[0];
    if (initialTrajectory === undefined) {
      return [];
    }
    return [{ regionId: initialTrajectory.regionId, regionIndex: 1, trajectory: initialTrajectory.trajectory }];
  }
  return [...regionsByCoordinate.values()].sort((left, right) =>
    left.regionIndex - right.regionIndex || left.trajectory - right.trajectory,
  );
}

function isTaskLoopComplete(
  groupId: string,
  loopDefinition: NonNullable<DAGDefinition['taskGroups'][number]['loop']>,
  definition: DAGDefinition,
  region: LoopRegionSnapshot | undefined,
  taskInstances: readonly TaskInstance[],
  xcoms: readonly XComRecord[],
): boolean {
  if (region === undefined) {
    return false;
  }
  const gate = taskInstances.find((candidate) =>
    candidate.taskId === loopDefinition.gateTaskId && candidate.mapIndex === -1 &&
    candidate.regionId === region.regionId && candidate.regionIndex === region.regionIndex,
  );
  if (gate === undefined) {
    return false;
  }
  if (gate.state === 'failed' || gate.state === 'upstream_failed' || gate.state === 'skipped' || gate.state === 'removed') {
    return true;
  }
  if (gate.state !== 'success') {
    return false;
  }

  const unfinishedBodyTask = definition.tasks
    .filter((task) => task.loopGroupId === groupId && task.taskId !== loopDefinition.gateTaskId && !task.teardown)
    .some((bodyTask) => {
      const bodyInstances = taskInstances.filter((candidate) =>
        candidate.taskId === bodyTask.taskId && candidate.mapIndex >= -1 &&
        candidate.regionId === region.regionId && candidate.regionIndex === region.regionIndex,
      );
      return bodyInstances.length === 0 || bodyInstances.some((candidate) => !isTerminalTaskState(candidate.state));
    });
  if (unfinishedBodyTask) {
    return false;
  }

  const gateResult = xcoms.find((xcom) =>
    xcom.taskId === loopDefinition.gateTaskId && xcom.mapIndex === -1 && xcom.key === 'return_value' &&
    xcom.regionId === region.regionId && xcom.regionIndex === region.regionIndex,
  )?.value;
  return !isLoopDecision(gateResult) || gateResult.stop || region.regionIndex >= loopDefinition.maxIterations;
}

