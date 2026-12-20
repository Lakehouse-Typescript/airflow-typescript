import {
  CronPartitionTimetable, CronScheduleExhaustedError, CronTriggerTimetable, MultipleCronTriggerTimetable,
} from './timetable/cron.js';
import { EventsTimetable } from './timetable/events.js';
import { isValidPartitionKey } from './partition-key.js';
import { validateTimeRestriction } from './timetable/types.js';
import type { DagRunInfo, TimeRestriction, Timetable } from './timetable/types.js';
import type { DagRun } from './types.js';

type ScheduleDate = Date | string | null | undefined;

interface ScheduleBounds {
  readonly startDate: ScheduleDate;
  readonly endDate: ScheduleDate;
  readonly catchup: boolean;
  readonly tasks: readonly { readonly startDate?: ScheduleDate; readonly endDate?: ScheduleDate }[];
}

export function nextScheduledRunInfo(
  timetable: Timetable | null,
  bounds: ScheduleBounds,
  lastRun: DagRunInfo | null,
  now: Date,
): DagRunInfo | null {
  if (timetable === null) return null;
  if (Number.isNaN(now.getTime())) throw new TypeError('Scheduler time must be a valid date.');
  const { earliest, latest } = getScheduleBounds(bounds);
  if (earliest !== null && latest !== null && earliest.getTime() > latest.getTime()) return null;
  return nextTimetableRunInfo(timetable, lastRun, { earliest, latest, catchup: bounds.catchup, now: new Date(now) });
}

export function nextTimetableRunInfo(
  timetable: Timetable,
  lastRun: DagRunInfo | null,
  restriction: TimeRestriction,
): DagRunInfo | null {
  validateTimeRestriction(restriction);
  try {
    const next = timetable.nextRunInfo(lastRun, restriction);
    if (next !== null) {
      validateRunInfo(next);
      if (timetable.partitioned === true && next.partitionKey == null) {
        throw new TypeError('A partitioned timetable must return a partitionKey.');
      }
      if (timetable.partitioned !== true && timetable.partitionedAtRuntime !== true && next.partitionKey != null) {
        throw new TypeError('A timetable must be partitioned to return a partitionKey.');
      }
      if (timetable.partitioned !== true && next.logicalDate === null) {
        throw new TypeError('A time-based timetable must return a logical date and data interval.');
      }
    }
    return next;
  } catch (error) {
    if (error instanceof CronScheduleExhaustedError) return null;
    throw error;
  }
}

export function validateRunInfo(info: DagRunInfo): void {
  if (typeof info !== 'object' || info === null ||
      (info.logicalDate === null) !== (info.dataInterval === null) ||
      (info.dataInterval !== null && typeof info.dataInterval !== 'object')) {
    throw new TypeError('A timetable must return a logical date and data interval together.');
  }
  const dates: [string, unknown][] = [['runAfter', info.runAfter]];
  if (info.dataInterval !== null) {
    dates.push(['logicalDate', info.logicalDate], ['dataInterval.start', info.dataInterval.start],
      ['dataInterval.end', info.dataInterval.end]);
  }
  for (const [name, value] of dates) {
    if (!(value instanceof Date) || Number.isNaN(value.getTime())) {
      throw new TypeError(`Timetable ${name} must be a valid Date.`);
    }
  }
  if (info.dataInterval !== null && info.dataInterval.end.getTime() < info.dataInterval.start.getTime()) {
    throw new RangeError('Timetable dataInterval.end must be at or after dataInterval.start.');
  }
  if (info.dataInterval !== null && info.logicalDate.getTime() !== info.dataInterval.start.getTime()) {
    throw new TypeError('Timetable logicalDate must equal dataInterval.start.');
  }
  if (info.partitionDate != null && (!(info.partitionDate instanceof Date) || Number.isNaN(info.partitionDate.getTime()))) {
    throw new TypeError('Timetable partitionDate must be a valid Date.');
  }
  if (info.partitionKey != null && !isValidPartitionKey(info.partitionKey)) {
    throw new TypeError('Timetable partitionKey must be a non-empty string of at most 250 characters.');
  }
  if (info.partitionDate != null && info.partitionKey == null) {
    throw new TypeError('Timetable partitionDate requires a partitionKey.');
  }
}

export function usesTimeScheduleCursor(
  timetable: Timetable | null,
  bounds: ScheduleBounds,
  lastRun: DagRunInfo | null,
): boolean {
  if (timetable instanceof EventsTimetable && !bounds.catchup) return true;
  return lastRun === null && getScheduleBounds(bounds).earliest === null &&
    (timetable instanceof CronTriggerTimetable || timetable instanceof MultipleCronTriggerTimetable);
}

export function automatedRunInfo(run: DagRun, timetable: Timetable | null): DagRunInfo {
  if ((run.dataIntervalStart === null) !== (run.dataIntervalEnd === null) ||
      (run.logicalDate === null && run.dataIntervalStart !== null)) {
    throw new Error(`DAG run "${run.dagId}/${run.runId}" has an inconsistent time interval.`);
  }
  const partitionDate = run.partitionDate ?? (run.runType === 'backfill' && run.logicalDate === null &&
    timetable instanceof CronPartitionTimetable ? run.runAfter : null);
  const common = { runAfter: run.runAfter, partitionKey: run.partitionKey, partitionDate };
  if (run.logicalDate === null) return Object.freeze({ ...common, logicalDate: null, dataInterval: null });
  const dataInterval = run.dataIntervalStart !== null && run.dataIntervalEnd !== null
    ? Object.freeze({ start: run.dataIntervalStart, end: run.dataIntervalEnd })
    : timetable?.inferManualDataInterval?.(run.runAfter) ??
      Object.freeze({ start: run.logicalDate, end: run.logicalDate });
  return Object.freeze({
    ...common,
    logicalDate: new Date(dataInterval.start),
    dataInterval,
  });
}

export function getScheduleBounds(bounds: ScheduleBounds): { readonly earliest: Date | null; readonly latest: Date | null } {
  let earliest = scheduleDate(bounds.startDate);
  let latest = scheduleDate(bounds.endDate);
  for (const task of bounds.tasks) {
    const start = scheduleDate(task.startDate);
    if (start !== null && (earliest === null || start < earliest)) earliest = start;
  }
  if (bounds.tasks.every((task) => task.endDate != null)) {
    for (const task of bounds.tasks) {
      const end = scheduleDate(task.endDate);
      if (end !== null && (latest === null || end > latest)) latest = end;
    }
  }
  return { earliest, latest };
}

function scheduleDate(value: ScheduleDate): Date | null {
  return value == null ? null : new Date(value instanceof Date ? value.getTime() : value);
}
