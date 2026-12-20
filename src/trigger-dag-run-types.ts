import { parseAirflowDate } from './airflow-date.js';
import { cloneJsonValue } from './triggers.js';
import type { JsonValue } from './triggers.js';
import type { DagRunState } from './types.js';

export interface DagRunIdentity {
  readonly dagId: string;
  readonly runId: string;
}

export type TriggerDagRunParent =
  | (DagRunIdentity & { readonly executionLease: string })
  | (DagRunIdentity & { readonly workloadId: string; readonly workerId: string });

export interface TriggerDagRunRequest extends DagRunIdentity {
  readonly logicalDate: string | null;
  readonly runAfter: string;
  readonly conf: Readonly<Record<string, JsonValue>>;
  readonly resetDagRun: boolean;
  readonly failWhenDagIsPaused: boolean;
  readonly note?: string | null;
}

export interface TriggerDagRunResult {
  readonly status: 'created' | 'reset' | 'exists';
  readonly runId: string;
}

export { TriggerDagPausedError } from './error-definitions.js';

export { TriggerDagRunError } from './error-definitions.js';

const states = new Set<DagRunState>(['queued', 'running', 'success', 'failed']);

export function normalizeDagRunIdentity(value: unknown): DagRunIdentity {
  if (value === null || typeof value !== 'object' || Array.isArray(value)) {
    throw new TypeError('A DAG run identity must be an object.');
  }
  const input = value as Record<string, unknown>;
  for (const name of ['dagId', 'runId'] as const) {
    const id = input[name];
    if (typeof id !== 'string' || id.trim().length === 0 || id.length > 250 || /[\u0000-\u001f]/u.test(id)) {
      throw new TypeError(name + ' must be a non-empty identifier of at most 250 characters.');
    }
  }
  return Object.freeze({ dagId: input.dagId as string, runId: input.runId as string });
}

export function normalizeTriggerDagRunRequest(value: unknown): TriggerDagRunRequest {
  const identity = normalizeDagRunIdentity(value);
  const input = value as Record<string, unknown>;
  if (typeof input.resetDagRun !== 'boolean' || typeof input.failWhenDagIsPaused !== 'boolean') {
    throw new TypeError('DAG run trigger flags must be booleans.');
  }
  if (input.note != null && (typeof input.note !== 'string' || [...input.note].length > 1000)) {
    throw new TypeError('DAG run notes must be strings of at most 1000 characters.');
  }
  if (typeof input.logicalDate !== 'string' && input.logicalDate !== null || typeof input.runAfter !== 'string') {
    throw new TypeError('A DAG run requires a runAfter timestamp and a logicalDate timestamp or null.');
  }
  const conf = cloneJsonValue(input.conf, 'DAG run configuration');
  if (conf === null || typeof conf !== 'object' || Array.isArray(conf)) {
    throw new TypeError('DAG run configuration must be an object.');
  }
  return Object.freeze({
    ...identity,
    logicalDate: input.logicalDate === null ? null : parseAirflowDate(input.logicalDate, 'logicalDate').toISOString(),
    runAfter: parseAirflowDate(input.runAfter, 'runAfter').toISOString(),
    conf: conf as Readonly<Record<string, JsonValue>>,
    resetDagRun: input.resetDagRun,
    failWhenDagIsPaused: input.failWhenDagIsPaused,
    ...(input.note === undefined ? {} : { note: input.note as string | null }),
  });
}

export function normalizeDagRunStates(value: unknown, defaults: readonly DagRunState[], name: string): readonly DagRunState[] {
  if (value == null) return Object.freeze([...defaults]);
  if (!Array.isArray(value) || value.some((state: unknown) => typeof state !== 'string' || !states.has(state as DagRunState))) {
    throw new TypeError(name + ' must be a list of DAG run states.');
  }
  return Object.freeze([...new Set(value as DagRunState[])]);
}

export function normalizeDagRunState(value: unknown): DagRunState | null {
  if (value === null) return null;
  if (typeof value !== 'string' || !states.has(value as DagRunState)) throw new TypeError('Invalid DAG run state.');
  return value as DagRunState;
}
