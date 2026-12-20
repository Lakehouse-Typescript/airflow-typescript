import { parseAirflowDate } from './airflow-date.js';
import type { TaskDefinition } from './dag.js';

export interface ExternalClearTarget {
  readonly dagId: string;
  readonly taskId: string;
  readonly logicalDate: string;
  readonly recursionDepth: number;
}

export function resolveExternalClearTarget(
  arguments_: Readonly<Record<string, unknown>>,
  recursionDepth: number,
  fallbackDate: Date | null,
): ExternalClearTarget | null {
  const dagId = externalId(arguments_.externalDagId, 'External DAG ID');
  const taskId = externalId(arguments_.externalTaskId, 'External task ID');
  const date = arguments_.logicalDate == null ? fallbackDate : parseAirflowDate(arguments_.logicalDate, 'External logical date');
  if (date === null) return null;
  if (!Number.isSafeInteger(recursionDepth) || recursionDepth < 1) {
    throw new RangeError('External clear recursion depth must be a positive safe integer.');
  }
  return Object.freeze({ dagId, taskId, logicalDate: date.toISOString(), recursionDepth });
}

export function declaredExternalClearTarget(
  task: TaskDefinition,
  logicalDate: Date | null,
): ExternalClearTarget | null | undefined {
  const depth = task.externalClearMarkerDepth;
  if (depth === undefined) return null;
  if (task.mappingInputs.length > 0 || task.mappedGroupId != null) return undefined;
  const arguments_ = task.partialArguments;
  const targetDate = arguments_.targetLogicalDate ?? arguments_.logicalDate;
  for (const value of [arguments_.externalDagId, arguments_.externalTaskId, targetDate]) {
    if (value != null && (typeof value !== 'string' || /\{\{|\{%|\{#/u.test(value))) return undefined;
  }
  try {
    return resolveExternalClearTarget({ ...arguments_, logicalDate: targetDate }, depth, logicalDate);
  } catch {
    return undefined;
  }
}

export function reportedExternalClearTarget(value: unknown): ExternalClearTarget | null {
  if (value === null || typeof value !== 'object' || Array.isArray(value)) return null;
  const target = value as Record<string, unknown>;
  if (typeof target.recursionDepth !== 'number' || typeof target.logicalDate !== 'string') return null;
  try {
    return resolveExternalClearTarget({
      externalDagId: target.dagId,
      externalTaskId: target.taskId,
      logicalDate: target.logicalDate,
    }, target.recursionDepth, null);
  } catch {
    return null;
  }
}

function externalId(value: unknown, name: string): string {
  if (typeof value !== 'string' || value.trim().length === 0 || value.length > 250 || value.includes('\u001f')) {
    throw new TypeError(name + ' must be a non-empty identifier of at most 250 characters.');
  }
  return value;
}
