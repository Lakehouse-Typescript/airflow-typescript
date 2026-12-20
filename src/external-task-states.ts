import type { DagRunState, TaskState } from './types.js';

export interface ExternalTaskStateQuery {
  readonly dagId: string;
  readonly logicalDates: readonly string[];
  readonly taskIds?: readonly string[];
  readonly taskGroupId?: string;
}

export interface ExternalTaskStateRun {
  readonly runId: string;
  readonly logicalDate: string;
  readonly state: DagRunState;
  readonly targetTaskIds: readonly string[];
  readonly tasks: readonly { readonly taskId: string; readonly mapIndex: number; readonly state: TaskState }[];
}

export interface ExternalTaskStateSnapshot {
  readonly dagExists: boolean;
  readonly missingTargets: readonly string[];
  readonly runs: readonly ExternalTaskStateRun[];
}

export interface ExternalTaskStateCriteria {
  readonly allowedStates: readonly string[];
  readonly failedStates: readonly string[];
  readonly skippedStates: readonly string[];
  readonly checkExistence: boolean;
}

export type ExternalTaskStateOutcome = 'waiting' | 'success' | 'failed' | 'skipped' | 'missing';

const dagStates = new Set(['queued', 'running', 'success', 'failed']);
const taskStates = new Set([
  'none', 'scheduled', 'queued', 'running', 'success', 'restarting', 'failed',
  'up_for_retry', 'up_for_reschedule', 'upstream_failed', 'skipped', 'deferred', 'awaiting_input', 'removed',
]);

export function normalizeExternalTaskStateQuery(value: unknown): ExternalTaskStateQuery {
  if (value === null || typeof value !== 'object' || Array.isArray(value)) {
    throw new TypeError('An external task state query must be an object.');
  }
  const input = value as Record<string, unknown>;
  const id = (item: unknown, name: string): string => {
    if (typeof item !== 'string' || item.trim().length === 0 || item.length > 250 || item.includes('\u001f')) {
      throw new TypeError(name + ' must be a non-empty identifier of at most 250 characters.');
    }
    return item;
  };
  const dagId = id(input.dagId, 'External DAG ID');
  if (!Array.isArray(input.logicalDates) || input.logicalDates.length < 1 || input.logicalDates.length > 500) {
    throw new TypeError('External logical dates must contain between 1 and 500 timestamps.');
  }
  const logicalDates = input.logicalDates.map((date: unknown) => {
    if (typeof date !== 'string' || !Number.isFinite(Date.parse(date))) {
      throw new TypeError('External logical dates must be valid timestamps.');
    }
    return new Date(date).toISOString();
  });
  if (input.taskIds !== undefined && (!Array.isArray(input.taskIds) || input.taskIds.length > 1000)) {
    throw new TypeError('External task IDs must be a list of at most 1000 identifiers.');
  }
  const taskIds = input.taskIds === undefined ? [] : [...new Set(input.taskIds.map((item: unknown) => id(item, 'External task ID')))];
  const taskGroupId = input.taskGroupId === undefined ? undefined : id(input.taskGroupId, 'External task group ID');
  if (taskIds.length > 0 && taskGroupId !== undefined) {
    throw new TypeError('External task IDs and task group ID are mutually exclusive.');
  }
  return Object.freeze({
    dagId,
    logicalDates: Object.freeze([...new Set(logicalDates)]),
    ...(taskIds.length === 0 ? {} : { taskIds: Object.freeze(taskIds) }),
    ...(taskGroupId === undefined ? {} : { taskGroupId }),
  });
}

export function normalizeExternalTaskStateCriteria(value: unknown, taskTarget: boolean): ExternalTaskStateCriteria {
  if (value === null || typeof value !== 'object' || Array.isArray(value)) {
    throw new TypeError('External task state criteria must be an object.');
  }
  const input = value as Record<string, unknown>;
  const valid = taskTarget ? taskStates : dagStates;
  const seen = new Set<string>();
  const states = (key: string, fallback: readonly string[]): readonly string[] => {
    const list = input[key] ?? fallback;
    if (!Array.isArray(list) || list.some((state: unknown) => typeof state !== 'string' || !valid.has(state))) {
      throw new TypeError(key + ' must contain valid ' + (taskTarget ? 'task' : 'DAG run') + ' states.');
    }
    for (const state of list as string[]) {
      if (seen.has(state)) throw new TypeError('External sensor state lists must be distinct.');
      seen.add(state);
    }
    return Object.freeze([...(list as string[])]);
  };
  const allowedStates = states('allowedStates', ['success']);
  if (allowedStates.length === 0) {
    seen.add('success');
  }
  const failedStates = states('failedStates', []);
  const skippedStates = states('skippedStates', []);
  if (input.checkExistence !== undefined && typeof input.checkExistence !== 'boolean') {
    throw new TypeError('checkExistence must be a boolean.');
  }
  return Object.freeze({
    allowedStates: allowedStates.length === 0 ? Object.freeze(['success']) : allowedStates,
    failedStates, skippedStates, checkExistence: input.checkExistence === true,
  });
}

export function evaluateExternalTaskStates(
  query: ExternalTaskStateQuery,
  criteria: ExternalTaskStateCriteria,
  snapshot: ExternalTaskStateSnapshot,
): ExternalTaskStateOutcome {
  if (criteria.checkExistence && (!snapshot.dagExists || snapshot.missingTargets.length > 0)) return 'missing';
  if (!snapshot.dagExists) return 'waiting';
  const taskTarget = query.taskIds !== undefined || query.taskGroupId !== undefined;
  const dates = new Set(query.logicalDates);
  const matchedDates = new Set<string>();
  const allowed = new Set(criteria.allowedStates);
  const failed = new Set(criteria.failedStates);
  const skipped = new Set(criteria.skippedStates);
  let waiting = false;
  let hasFailed = false;
  let hasSkipped = false;
  const inspect = (state: string): void => {
    if (failed.has(state)) hasFailed = true;
    if (skipped.has(state)) hasSkipped = true;
    if (!allowed.has(state)) waiting = true;
  };
  for (const run of snapshot.runs) {
    if (!dates.has(run.logicalDate)) continue;
    matchedDates.add(run.logicalDate);
    if (!taskTarget) {
      inspect(run.state);
      continue;
    }
    const targets = new Set(run.targetTaskIds);
    const seen = new Set<string>();
    for (const task of run.tasks) {
      if (!targets.has(task.taskId) || task.state === 'removed') continue;
      seen.add(task.taskId);
      inspect(task.state);
    }
    if (targets.size === 0 || seen.size !== targets.size) waiting = true;
  }
  if (hasFailed) return 'failed';
  if (hasSkipped) return 'skipped';
  return waiting || matchedDates.size !== dates.size ? 'waiting' : 'success';
}
