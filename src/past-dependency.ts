import type { TaskDefinition } from './dag.js';
import { getDagRunDefinitionVersionId } from './dag-run-types.js';
import type { MetadataStore } from './storage/metadata-store.js';
import type { DagRun, TaskState } from './types.js';

type PastTaskOptions = Pick<TaskDefinition, 'taskId' | 'dependsOnPast' | 'waitForDownstream' | 'ignoreFirstDependsOnPast'> & {
  readonly startDate?: Date | string | null;
};
export type PastTaskStates = ReadonlyMap<string, readonly { readonly state: TaskState }[]>;

export function evaluatePastTaskDependency(
  task: PastTaskOptions,
  downstreamIds: readonly string[],
  previousStates: PastTaskStates | null,
  hasPriorTask: boolean,
  firstBackfillRun = false,
): string | null {
  if ((!task.dependsOnPast && !task.waitForDownstream) || firstBackfillRun || previousStates === null) return null;
  const states = previousStates.get(task.taskId) ?? [];
  if (states.length === 0) {
    return task.ignoreFirstDependsOnPast && !hasPriorTask
      ? null : 'The previous task instance has not run yet.';
  }
  if (states.some(({ state }) => state !== 'success' && state !== 'skipped')) {
    return 'Previous task instances are not in a successful state.';
  }
  if (task.waitForDownstream && downstreamIds.some((id) =>
    (previousStates.get(id) ?? []).some(({ state }) => state !== 'success' && state !== 'skipped'))) {
    return 'Downstream tasks in the previous run have not completed successfully.';
  }
  return null;
}

export async function getPastTaskDependency(
  store: MetadataStore,
  run: Pick<DagRun, 'dagId' | 'runId' | 'logicalDate' | 'runType'>,
  catchup: boolean,
  task: PastTaskOptions,
  downstreamIds: readonly string[],
): Promise<string | null> {
  if ((!task.dependsOnPast && !task.waitForDownstream) || run.logicalDate === null) return null;
  if (run.runType === 'backfill' && await store.isFirstBackfillRun(run.dagId, run.runId)) return null;
  const previous = await store.getPreviousDagRunForDependency(run.dagId, run.logicalDate, catchup);
  if (previous === null) return null;
  if (catchup && task.startDate != null && previous.logicalDate !== null &&
      previous.logicalDate.getTime() < new Date(task.startDate).getTime()) return null;
  const states = new Map<string, { readonly state: TaskState }[]>();
  const relevantTaskIds = task.waitForDownstream ? [task.taskId, ...downstreamIds] : [task.taskId];
  for (const instance of await store.listTaskInstanceStatesForTasks(run.dagId, previous.runId, relevantTaskIds)) {
    const group = states.get(instance.taskId) ?? [];
    group.push(instance);
    states.set(instance.taskId, group);
  }
  if (task.ignoreFirstDependsOnPast && !states.has(task.taskId) &&
      (previous.state === 'queued' || previous.state === 'running')) {
    const versionId = getDagRunDefinitionVersionId(previous);
    const version = versionId === null ? null : await store.getDagVersionById(run.dagId, versionId);
    if (version === null || version.versionData.tasks.some((candidate) => candidate.taskId === task.taskId)) {
      return 'The previous task instance has not been created yet.';
    }
  }
  const hasPriorTask = task.ignoreFirstDependsOnPast === true && !states.has(task.taskId)
    ? await store.hasTaskInstanceBefore(run.dagId, task.taskId, run.logicalDate) : false;
  return evaluatePastTaskDependency(task, downstreamIds, states, hasPriorTask);
}
