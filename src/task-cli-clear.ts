import { getAirflowConfigBoolean } from './config.js';
import { collectPages, matchRegularExpression } from './cli-common.js';
import { getDagRunDefinitionVersionId } from './dag-run-types.js';
import { planDependentTaskClears } from './external-clear-planner.js';
import { clearTaskInstanceKey, createTaskInstanceClearTarget, selectTaskInstancesForClear } from './task-clear-selection.js';
import { parseZonedDate } from './zoned-date.js';
import type { DAGDefinition } from './dag.js';
import type { DagDefinitionRecord, DagRunRecord, MetadataStore } from './storage/metadata-store.js';
import type { TaskInstance } from './types.js';

export interface TaskClearOptions {
  readonly dag: string;
  readonly dagRegex: boolean;
  readonly bundleNames: readonly string[];
  readonly taskRegex?: string;
  readonly startDate?: string;
  readonly endDate?: string;
  readonly onlyFailed: boolean;
  readonly onlyRunning: boolean;
  readonly upstream: boolean;
  readonly downstream: boolean;
}

interface ClearSelection {
  readonly instance: TaskInstance;
  readonly dag: DagDefinitionRecord;
  readonly definition: DAGDefinition;
}

export interface TaskClearPreview {
  readonly instance: TaskInstance;
  readonly action: 'clear' | 'supersede';
  readonly forksLoop: boolean;
}

export async function planTaskCliClear(store: MetadataStore, options: TaskClearOptions): Promise<readonly ClearSelection[]> {
  if (options.onlyFailed && options.onlyRunning) throw new Error('Choose either --only-failed or --only-running.');
  let dags: readonly DagDefinitionRecord[];
  if (options.dagRegex) {
    const records = await collectPages(undefined, 0, (limit, offset) => store.listDagDefinitions({ limit, offset }));
    const matches = new Set(await matchRegularExpression(options.dag, records.map((record) => record.definition.dagId), 'DAG ID'));
    dags = records.filter((record) => matches.has(record.definition.dagId));
  } else {
    const dag = await store.getDagDefinitionRecord(options.dag);
    if (dag === null) throw new Error('DAG "' + options.dag + '" was not found.');
    dags = [dag];
  }
  if (options.bundleNames.length > 0) dags = dags.filter((dag) => dag.bundleName !== null && options.bundleNames.includes(dag.bundleName));
  if (dags.length === 0) throw new Error('No DAGs match the requested selection.');
  const versions = new Map<string, Promise<DAGDefinition>>();
  const getVersion = (dagId: string, versionId: string): Promise<DAGDefinition> => {
    const key = JSON.stringify([dagId, versionId]);
    let pending = versions.get(key);
    if (pending === undefined) {
      pending = store.getDagVersionById(dagId, versionId).then((version) => {
        if (version === null) throw new Error('A selected DAG version is unavailable.');
        return version.versionData;
      });
      versions.set(key, pending);
    }
    return pending;
  };
  const contexts: Array<{ dag: DagDefinitionRecord; run: DagRunRecord; definition: DAGDefinition }> = [];
  for (const dag of dags) {
    const timezone = dag.definition.timezone;
    const start = options.startDate === undefined ? undefined : parseZonedDate(options.startDate, timezone, '--start-date');
    const end = options.endDate === undefined ? undefined : parseZonedDate(options.endDate, timezone, '--end-date');
    if (start !== undefined && end !== undefined && start > end) throw new Error('--end-date must be at or after --start-date.');
    const runs = await collectPages(undefined, 0, (limit, offset) => store.listDagRunBatchRecords({
      dagIds: [dag.definition.dagId], pageLimit: limit, pageOffset: offset,
      ...(start === undefined ? {} : { logicalDateGte: start }), ...(end === undefined ? {} : { logicalDateLte: end }),
    }));
    for (const run of runs) {
      const versionId = getDagRunDefinitionVersionId(run.dagRun);
      let definition = dag.definition;
      if (!run.dagRun.bundleVersioningDisabled && versionId !== null) {
        definition = await getVersion(dag.definition.dagId, versionId);
      }
      contexts.push({ dag, run, definition });
    }
  }
  const allTaskIds = [...new Set(contexts.flatMap(({ definition }) => definition.tasks.map((task) => task.taskId)))];
  const matchingTasks = new Set(options.taskRegex === undefined ? allTaskIds
    : await matchRegularExpression(options.taskRegex, allTaskIds, 'task ID'));
  const selections = new Map<string, ClearSelection>();
  for (const { dag, run, definition } of contexts) {
    const roots = definition.tasks.filter((task) => matchingTasks.has(task.taskId)).map((task) => task.taskId);
    if (roots.length === 0) continue;
    const instances = await store.listTaskInstances(run.dagRun.dagId, run.dagRun.runId);
    const selected = selectTaskInstancesForClear(definition, instances, {
      taskIds: new Set(roots), mapIndexes: new Map(roots.map((id) => [id, null])),
      onlyFailed: options.onlyFailed, onlyRunning: options.onlyRunning,
      includeUpstream: options.upstream, includeDownstream: options.downstream,
    });
    for (const instance of selected) {
      const taskDefinition = instance.dagVersionId == null ? definition : await getVersion(instance.dagId, instance.dagVersionId);
      selections.set(clearTaskInstanceKey(instance), { instance, dag, definition: taskDefinition });
    }
  }
  if (options.downstream) {
    for (const dag of dags) {
      const selected = [...selections.values()].filter((selection) => selection.instance.dagId === dag.definition.dagId);
      if (selected.length === 0) continue;
      const runs = contexts.filter((context) => context.dag === dag).map((context) => context.run);
      const dependents = await planDependentTaskClears(store, selected.map(({ instance }) => instance), dag, runs, {
        onlyFailed: options.onlyFailed, onlyRunning: options.onlyRunning, canClearDag: async () => true,
      });
      for (const selection of dependents) {
        const key = clearTaskInstanceKey(selection.instance);
        if (!selections.has(key)) selections.set(key, selection);
      }
    }
  }
  return [...selections.values()];
}

export async function previewTaskCliClear(
  store: MetadataStore, selections: readonly ClearSelection[], options: TaskClearOptions,
): Promise<readonly TaskClearPreview[]> {
  const preview = new Map<string, TaskClearPreview>(selections.map(({ instance }) => [
    clearTaskInstanceKey(instance), { instance, action: 'clear', forksLoop: false },
  ]));
  if (options.onlyFailed || options.onlyRunning) return [...preview.values()];
  const forks = new Map<string, ReturnType<typeof createTaskInstanceClearTarget>>();
  for (const { instance, definition } of selections) {
    const target = createTaskInstanceClearTarget(instance, definition);
    if (target.loopGroupId == null || target.regionIndex == null || target.taskId !== target.loopGateTaskId) continue;
    const key = JSON.stringify([target.dagId, target.runId, target.loopGroupId]);
    const previous = forks.get(key);
    if (previous === undefined || target.regionIndex < (previous.regionIndex ?? Infinity)) forks.set(key, target);
  }
  for (const target of forks.values()) {
    const instances = await store.listTaskInstances(target.dagId, target.runId);
    for (const instance of instances) {
      const key = clearTaskInstanceKey(instance);
      if (instance.regionIndex != null && instance.regionIndex > target.regionIndex! && target.loopTaskIds?.includes(instance.taskId)) {
        preview.set(key, { instance, action: 'supersede', forksLoop: false });
      }
    }
    const key = clearTaskInstanceKey(target);
    const entry = preview.get(key);
    if (entry !== undefined) preview.set(key, { ...entry, forksLoop: true });
  }
  return [...preview.values()];
}

export async function applyTaskCliClear(
  store: MetadataStore, selections: readonly ClearSelection[], options: TaskClearOptions, keepTaskState: boolean,
) {
  const targets = selections.map(({ instance, dag, definition }) => createTaskInstanceClearTarget(instance, definition,
    dag.definition.rerunWithLatestVersion ?? getAirflowConfigBoolean('core', 'rerun_with_latest_version') ?? false));
  return await store.clearTaskInstances(targets, {
    resetDagRuns: true, keepTaskState, includeLaterLoopIterations: !options.onlyFailed && !options.onlyRunning,
  });
}
