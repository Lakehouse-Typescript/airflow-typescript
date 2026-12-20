import type { DagRun, DagRunTriggeredBy, DagRunType } from './types.js';

export function getDagRunDefinitionVersionId(
  run: Pick<DagRun, 'createdDagVersionId' | 'executionDagVersionId'> | null | undefined,
): string | null {
  return run?.executionDagVersionId ?? run?.createdDagVersionId ?? null;
}

export function resolveDagRunTriggeredBy(
  runType: DagRunType,
  value: DagRunTriggeredBy | null | undefined,
): DagRunTriggeredBy | null {
  if (value === undefined) {
    if (runType === 'scheduled') return 'timetable';
    if (runType === 'operator_triggered') return 'operator';
    if (runType === 'asset_triggered') return 'asset';
    if (runType === 'backfill') return 'backfill';
    return null;
  }
  if (value !== null && !['cli', 'operator', 'rest_api', 'ui', 'test', 'timetable', 'asset', 'backfill'].includes(value)) {
    throw new TypeError('DAG run triggered_by is unsupported.');
  }
  return value;
}

export class DagRunTypeNotAllowedError extends TypeError {
  constructor(dagId: string, runType: DagRunType) {
    super(`DAG "${dagId}" does not allow ${runType} runs.`);
    this.name = 'DagRunTypeNotAllowedError';
  }
}

export function isDagRunTypeAllowed(
  allowed: readonly DagRunType[] | null | undefined,
  runType: DagRunType,
): boolean {
  return allowed == null || allowed.length === 0 || allowed.includes(runType);
}

export function assertDagRunTypeAllowed(
  dagId: string,
  allowed: readonly DagRunType[] | null | undefined,
  runType: DagRunType,
): void {
  if (!isDagRunTypeAllowed(allowed, runType)) {
    throw new DagRunTypeNotAllowedError(dagId, runType);
  }
}
