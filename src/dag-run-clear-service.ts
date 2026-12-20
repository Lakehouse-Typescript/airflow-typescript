import { getDagRunDefinitionVersionId } from './dag-run-types.js';
import { createTaskInstanceClearTarget } from './task-clear-selection.js';
import type { DagDefinitionRecord, DagRunRecord, MetadataStore } from './storage/metadata-store.js';
import type { TaskInstance } from './types.js';

export interface ClearDagRunOptions {
  readonly onlyFailed?: boolean;
  readonly onlyRunning?: boolean;
  readonly onlyNew?: boolean;
  readonly keepTaskState?: boolean;
  readonly runOnLatestVersion: boolean;
  readonly note?: string | null;
}

export type DagRunClearSelector =
  | { readonly runId: string }
  | { readonly partitionKey: string }
  | { readonly partitionDateStart?: Date; readonly partitionDateEnd?: Date };

export async function selectDagRunsForClear(
  store: MetadataStore, dagId: string, selector: DagRunClearSelector,
): Promise<readonly DagRunRecord[]> {
  if ('runId' in selector) {
    const record = await store.getDagRunRecord(dagId, selector.runId);
    return record === null ? [] : [record];
  }
  const start = 'partitionDateStart' in selector ? selector.partitionDateStart : undefined;
  const end = 'partitionDateEnd' in selector ? selector.partitionDateEnd : undefined;
  if (!('partitionKey' in selector) && start === undefined && end === undefined) {
    throw new TypeError('A partition date bound is required.');
  }
  if (start !== undefined && end !== undefined && start.getTime() > end.getTime()) {
    throw new RangeError('Partition date start must be on or before partition date end.');
  }
  const records: DagRunRecord[] = [];
  for (let offset = 0; ; ) {
    const page = await store.listDagRunBatchRecords({
      dagIds: [dagId], pageLimit: 500, pageOffset: offset, orderBy: ['partition_date', 'run_id'], orderByType: 'get',
      ...('partitionKey' in selector ? { partitionKey: selector.partitionKey } : {}),
      ...(start === undefined ? {} : { partitionDateGte: start }),
      ...(end === undefined ? {} : { partitionDateLt: new Date(end.getTime() + 1) }),
    });
    records.push(...page.items);
    offset += page.items.length;
    if (page.items.length === 0 || offset >= page.totalEntries) return records;
  }
}

export function matchesDagRunClearState(
  instance: TaskInstance, options: Pick<ClearDagRunOptions, 'onlyFailed' | 'onlyRunning'>,
): boolean {
  if (!options.onlyFailed && !options.onlyRunning) return true;
  return (options.onlyFailed === true && (instance.state === 'failed' || instance.state === 'upstream_failed')) ||
    (options.onlyRunning === true && instance.state === 'running');
}

export async function clearDagRun(
  store: MetadataStore, dag: DagDefinitionRecord, record: DagRunRecord, options: ClearDagRunOptions,
): Promise<{
  readonly state: 'cleared' | 'unchanged' | 'pending' | 'conflict' | 'not_found';
  readonly taskInstanceCount: number;
  readonly record?: DagRunRecord;
}> {
  if (options.onlyNew && (options.onlyFailed || options.onlyRunning)) {
    throw new TypeError('onlyNew cannot be combined with task state filters.');
  }
  const { dagId, runId } = record.dagRun;
  let state: 'cleared' | 'unchanged' | 'pending' | 'conflict' | 'not_found';
  let taskInstanceCount = 0;
  if (options.onlyNew) {
    state = await store.clearDagRunToLatestVersion(dagId, runId, dag.definition.tasks);
  } else {
    const [versioned] = await store.attachDagRunVersions([record]);
    const pinned = versioned?.dagVersions?.find((version) =>
      version.id === getDagRunDefinitionVersionId(record.dagRun))?.versionData ?? dag.definition;
    const definition = options.runOnLatestVersion || record.dagRun.bundleVersioningDisabled ? dag.definition : pinned;
    const instances = await store.listTaskInstances(dagId, runId);
    const selected = instances.filter((instance) => matchesDagRunClearState(instance, options));
    const targets = selected.map((instance) => createTaskInstanceClearTarget(instance, definition));
    const cleared = await store.clearTaskInstances(targets, {
      resetDagRuns: true,
      runOnLatestVersion: options.runOnLatestVersion,
      keepTaskState: options.keepTaskState ?? false,
      includeLaterLoopIterations: !options.onlyFailed && !options.onlyRunning,
    });
    state = cleared.state;
    taskInstanceCount = cleared.taskInstances.length;
  }
  if (state === 'conflict' || state === 'not_found') return { state, taskInstanceCount };
  if (options.note != null && await store.updateDagRunNote(dagId, runId, options.note) === null) {
    return { state: 'not_found', taskInstanceCount };
  }
  const updated = await store.getDagRunRecord(dagId, runId);
  return updated === null ? { state: 'not_found', taskInstanceCount } : { state, taskInstanceCount, record: updated };
}
