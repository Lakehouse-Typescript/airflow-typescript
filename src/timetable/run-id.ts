import { createRunIdSuffix, formatDagRunIdTimestamp, validateDagRunId } from '../dag-run-id.js';
import type { DagRunType } from '../types.js';
import type { DagRunInfo, Timetable, TimetableRunIdOptions } from './types.js';

export function generateTimetableRunId(
  timetable: Timetable | null, runType: DagRunType, info: Pick<DagRunInfo, 'runAfter' | 'dataInterval' | 'partitionKey'>,
): string {
  const options: TimetableRunIdOptions = Object.freeze({
    runType,
    runAfter: new Date(info.runAfter),
    dataInterval: info.dataInterval === null ? null : Object.freeze({
      start: new Date(info.dataInterval.start),
      end: new Date(info.dataInterval.end),
    }),
    partitionKey: info.partitionKey ?? null,
  });
  const runId = timetable?.generateRunId === undefined
    ? `${runType}__${formatDagRunIdTimestamp(options.runAfter)}`
    : timetable.generateRunId(options);
  validateDagRunId(runType, runId);
  return runId;
}

export function generatePartitionRunId(options: TimetableRunIdOptions): string {
  const suffix = createRunIdSuffix();
  const partition = options.partitionKey === null ? '' : `__${options.partitionKey}`;
  return `${options.runType}__${formatDagRunIdTimestamp(options.runAfter)}${partition}__${suffix}`;
}
