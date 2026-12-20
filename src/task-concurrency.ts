import type { TaskInstance } from './types.js';

export { TaskSlotClaimExpiredError } from './error-definitions.js';

export type TaskConcurrencyIdentity = Pick<
  TaskInstance, 'dagId' | 'runId' | 'taskId' | 'mapIndex' | 'regionId' | 'regionIndex'
>;

export function taskConcurrencyKey(instance: TaskConcurrencyIdentity): string {
  return JSON.stringify([
    instance.dagId, instance.runId, instance.taskId, instance.mapIndex,
    instance.regionId ?? null, instance.regionIndex ?? null,
  ]);
}

export function taskConcurrencyUsage(
  candidate: TaskConcurrencyIdentity,
  active: readonly TaskConcurrencyIdentity[],
  reservations: Iterable<TaskConcurrencyIdentity> = [],
): { readonly acrossRuns: number; readonly inRun: number } {
  const candidateKey = taskConcurrencyKey(candidate);
  const seen = new Set<string>();
  let acrossRuns = 0;
  let inRun = 0;
  for (const instance of [...active, ...reservations]) {
    if (instance.dagId !== candidate.dagId || instance.taskId !== candidate.taskId) continue;
    const key = taskConcurrencyKey(instance);
    if (key === candidateKey || seen.has(key)) continue;
    seen.add(key);
    acrossRuns += 1;
    if (instance.runId === candidate.runId) inRun += 1;
  }
  return { acrossRuns, inRun };
}
