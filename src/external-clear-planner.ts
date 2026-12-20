import type { DAGDefinition } from './dag.js';
import { getDagRunDefinitionVersionId } from './dag-run-types.js';
import { declaredExternalClearTarget, reportedExternalClearTarget } from './external-clear.js';
import type { ExternalClearTarget } from './external-clear.js';
import {
  clearDownstream, clearTaskInstanceKey, getSetupTeardownTaskIdsForRoots,
} from './task-clear-selection.js';
import type { DagDefinitionRecord, DagRunRecord, MetadataStore } from './storage/metadata-store.js';
import type { TaskInstance } from './types.js';
import { ExternalClearDepthExceeded } from './error-definitions.js';


export interface DependentClearSelection {
  readonly instance: TaskInstance;
  readonly run: DagRunRecord;
  readonly dag: DagDefinitionRecord;
  readonly definition: DAGDefinition;
}

export { ExternalClearDepthExceeded } from './error-definitions.js';

interface RunContext {
  readonly run: DagRunRecord;
  readonly dag: DagDefinitionRecord;
  readonly definition: DAGDefinition;
}

const taskIndexes = new WeakMap<DAGDefinition, ReadonlyMap<string, DAGDefinition['tasks'][number]>>();

function taskIndex(definition: DAGDefinition): ReadonlyMap<string, DAGDefinition['tasks'][number]> {
  let index = taskIndexes.get(definition);
  if (index === undefined) {
    index = new Map(definition.tasks.map((task) => [task.taskId, task]));
    taskIndexes.set(definition, index);
  }
  return index;
}

export async function planDependentTaskClears(
  store: MetadataStore,
  source: readonly TaskInstance[],
  sourceDag: DagDefinitionRecord,
  sourceRuns: readonly DagRunRecord[],
  options: {
    readonly onlyFailed: boolean;
    readonly onlyRunning: boolean;
    readonly canClearDag: (dagId: string) => Promise<boolean>;
  },
): Promise<readonly DependentClearSelection[]> {
  if (source.length === 0) return [];
  const dags = new Map<string, Promise<DagDefinitionRecord | null>>([[sourceDag.definition.dagId, Promise.resolve(sourceDag)]]);
  const runs = new Map(sourceRuns.map((run) => [runKey(run.dagRun.dagId, run.dagRun.runId), run]));
  const versions = new Map<string, Promise<DAGDefinition | null>>();
  const contexts = new Map<string, Promise<RunContext | null>>();
  const instancesByRun = new Map<string, Promise<readonly TaskInstance[]>>();
  const dates = new Map<string, Promise<readonly DagRunRecord[]>>();
  const permissions = new Map<string, Promise<boolean>>();
  const getDag = (dagId: string): Promise<DagDefinitionRecord | null> => {
    let result = dags.get(dagId);
    if (result === undefined) {
      result = store.getDagDefinitionRecord(dagId);
      dags.set(dagId, result);
    }
    return result;
  };
  const getVersion = (dagId: string, versionId: string): Promise<DAGDefinition | null> => {
    const key = runKey(dagId, versionId);
    let result = versions.get(key);
    if (result === undefined) {
      result = store.getDagVersionById(dagId, versionId).then((version) => version?.versionData ?? null);
      versions.set(key, result);
    }
    return result;
  };
  const getContext = (dagId: string, runId: string): Promise<RunContext | null> => {
    const key = runKey(dagId, runId);
    let result = contexts.get(key);
    if (result === undefined) {
      result = (async () => {
        const [dag, run] = await Promise.all([getDag(dagId), runs.get(key) ?? store.getDagRunRecord(dagId, runId)]);
        if (dag === null || run === null) return null;
        const versionId = getDagRunDefinitionVersionId(run.dagRun);
        const definition = run.dagRun.bundleVersioningDisabled || versionId === null
          ? dag.definition : await getVersion(dagId, versionId);
        if (definition === null) return null;
        return { dag, run, definition };
      })();
      contexts.set(key, result);
    }
    return result;
  };
  const getTarget = async (instance: TaskInstance): Promise<ExternalClearTarget | null> => {
    const context = await getContext(instance.dagId, instance.runId);
    if (context === null) return null;
    const definition = instance.dagVersionId == null ? context.definition
      : await getVersion(instance.dagId, instance.dagVersionId);
    const task = definition === null ? undefined : taskIndex(definition).get(instance.taskId);
    if (task?.externalClearMarkerDepth === undefined) return null;
    const declared = declaredExternalClearTarget(task, context.run.dagRun.logicalDate);
    if (declared !== undefined) return declared;
    const attempts = await store.getTaskInstanceAttempts(instance.dagId, instance.runId, instance.taskId,
      instance.mapIndex, instance.regionId ?? null, instance.regionIndex ?? null);
    for (let index = attempts.length - 1; index >= 0; index--) {
      const attempt = attempts[index]!;
      if (attempt.state !== 'success') continue;
      if (instance.state === 'success' && attempt.tryNumber !== instance.tryNumber) return null;
      return reportedExternalClearTarget(attempt.result);
    }
    return null;
  };

  const seen = new Set(source.map(clearTaskInstanceKey));
  const selected: DependentClearSelection[] = [];
  let frontier = [...source];
  let maxDepth: number | undefined;
  let depth = 0;
  while (frontier.length > 0) {
    const targets = new Map<string, ExternalClearTarget>();
    let levelMaxDepth = 0;
    for (const instance of frontier) {
      const target = await getTarget(instance);
      if (target === null) continue;
      let permission = permissions.get(target.dagId);
      if (permission === undefined) {
        permission = options.canClearDag(target.dagId);
        permissions.set(target.dagId, permission);
      }
      if (await permission) {
        levelMaxDepth = Math.max(levelMaxDepth, target.recursionDepth);
        const key = JSON.stringify([target.dagId, target.taskId, target.logicalDate]);
        if (!targets.has(key)) targets.set(key, target);
      }
    }
    if (targets.size === 0) break;
    maxDepth ??= levelMaxDepth;
    if (++depth > maxDepth) throw new ExternalClearDepthExceeded(maxDepth, targets.values().next().value!.dagId);
    frontier = [];
    for (const target of targets.values()) {
      const key = runKey(target.dagId, target.logicalDate);
      let matchingRuns = dates.get(key);
      if (matchingRuns === undefined) {
        matchingRuns = store.listDagRunRecordsForLogicalDate(target.dagId, target.logicalDate);
        dates.set(key, matchingRuns);
      }
      for (const run of await matchingRuns) {
        const context = await getContext(target.dagId, run.dagRun.runId);
        if (context === null) continue;
        const runId = run.dagRun.runId;
        const instanceKey = runKey(target.dagId, runId);
        let instances = instancesByRun.get(instanceKey);
        if (instances === undefined) {
          instances = store.listTaskInstances(target.dagId, runId);
          instancesByRun.set(instanceKey, instances);
        }
        for (const instance of selectDependents(context.definition, await instances, target.taskId, options)) {
          const identity = clearTaskInstanceKey(instance);
          if (seen.has(identity)) continue;
          seen.add(identity);
          selected.push({ instance, run: context.run, dag: context.dag, definition: context.definition });
          frontier.push(instance);
        }
      }
    }
  }
  return selected;
}

function selectDependents(
  definition: DAGDefinition,
  instances: readonly TaskInstance[],
  taskId: string,
  options: { readonly onlyFailed: boolean; readonly onlyRunning: boolean },
): readonly TaskInstance[] {
  const tasks = taskIndex(definition);
  if (!tasks.has(taskId) || !instances.some((instance) => instance.taskId === taskId)) return [];
  const downstream = clearDownstream(definition);
  const ids = new Set([taskId]);
  const pending = [taskId];
  while (pending.length > 0) {
    for (const child of downstream.get(pending.pop()!) ?? []) {
      if (!ids.has(child)) { ids.add(child); pending.push(child); }
    }
  }
  const roots = instances.filter((instance) => ids.has(instance.taskId) && (
    options.onlyFailed ? instance.state === 'failed' || instance.state === 'upstream_failed'
      : !options.onlyRunning || instance.state === 'running'));
  const selected = new Map(roots.map((instance) => [clearTaskInstanceKey(instance), instance]));
  const relatedByTask = new Map<string, ReadonlySet<string>>();
  const byTask = new Map<string, TaskInstance[]>();
  const byScope = new Map<string, TaskInstance>();
  const scopeKey = (taskId: string, mapIndex: number, regionId: string | null, regionIndex: number | null): string =>
    JSON.stringify([taskId, mapIndex, regionId, regionIndex]);
  for (const instance of instances) {
    const siblings = byTask.get(instance.taskId) ?? [];
    siblings.push(instance);
    byTask.set(instance.taskId, siblings);
    byScope.set(scopeKey(instance.taskId, instance.mapIndex, instance.regionId ?? null, instance.regionIndex ?? null), instance);
  }
  const expandedScopes = new Set<string>();
  for (const root of roots) {
    const rootTask = tasks.get(root.taskId)!;
    let related = relatedByTask.get(root.taskId);
    if (related === undefined) {
      related = getSetupTeardownTaskIdsForRoots(definition, [root.taskId]);
      relatedByTask.set(root.taskId, related);
    }
    for (const relatedId of related) {
      if (relatedId === root.taskId) continue;
      const task = tasks.get(relatedId);
      if (task === undefined) continue;
      const differentGroup = task.mappedGroupId != null && task.mappedGroupId !== rootTask.mappedGroupId;
      const mapped = task.mappingInputs.length > 0 || task.mappedGroupId != null;
      const sameLoop = rootTask.loopGroupId != null && rootTask.loopGroupId === task.loopGroupId;
      const key = differentGroup ? JSON.stringify([relatedId, 'all'])
        : scopeKey(relatedId, mapped ? root.mapIndex : -1,
          sameLoop ? root.regionId ?? null : null, sameLoop ? root.regionIndex ?? null : null);
      if (expandedScopes.has(key)) continue;
      expandedScopes.add(key);
      const candidates = differentGroup ? byTask.get(relatedId) ?? [] : [byScope.get(key)];
      for (const candidate of candidates) {
        if (candidate !== undefined) selected.set(clearTaskInstanceKey(candidate), candidate);
      }
    }
  }
  return [...selected.values()];
}

function runKey(dagId: string, id: string): string {
  return JSON.stringify([dagId, id]);
}
