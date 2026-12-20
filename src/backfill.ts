import type { DAGDefinition } from './dag.js';
import { assertDagRunTypeAllowed } from './dag-run-types.js';
import { getScheduleBounds, nextTimetableRunInfo, validateRunInfo } from './schedule-preview.js';
import {
  CronDataIntervalTimetable, CronPartitionTimetable, CronTriggerTimetable, MultipleCronTriggerTimetable,
} from './timetable/cron.js';
import { addDelta, DeltaDataIntervalTimetable, DeltaTriggerTimetable } from './timetable/delta.js';
import { deserializeTimetable, inferTimetableDefinition } from './timetable/serialization.js';
import type { DagRunInfo, DeltaDurationDefinition, TimeRestriction, Timetable, TimetableDefinition } from './timetable/types.js';

const DAY_MS = 86_400_000;
const MAX_DATE_MS = 8_640_000_000_000_000;

export type BackfillReprocessBehavior = 'none' | 'failed' | 'completed';
export type BackfillState = 'active' | 'completed' | 'cancelled';

export { BackfillAlreadyActiveError } from './error-definitions.js';

export { BackfillNoRunsError } from './error-definitions.js';

export { BackfillRunIdConflictError } from './error-definitions.js';

export { BackfillAlreadyCompletedError } from './error-definitions.js';

export interface BackfillOptions {
  readonly dagId: string;
  readonly fromDate: Date;
  readonly toDate: Date;
  readonly dagRunConf?: Readonly<Record<string, unknown>>;
  readonly reprocessBehavior?: BackfillReprocessBehavior;
  readonly maxActiveRuns?: number;
  readonly runBackwards?: boolean;
  readonly runOnLatestVersion?: boolean;
  readonly drainDag?: boolean;
}

export interface BackfillRecord extends BackfillOptions {
  readonly id: number;
  readonly dagRunConf: Readonly<Record<string, unknown>>;
  readonly reprocessBehavior: BackfillReprocessBehavior;
  readonly maxActiveRuns: number;
  readonly runBackwards: boolean;
  readonly runOnLatestVersion: boolean;
  readonly isPaused: boolean;
  readonly state: BackfillState;
  readonly createdAt: Date;
  readonly updatedAt: Date;
  readonly completedAt: Date | null;
}

export function planBackfillRuns(
  definition: DAGDefinition,
  fromDate: Date,
  toDate: Date,
  runBackwards = false,
  now = new Date(),
  reprocessBehavior: BackfillReprocessBehavior = 'none',
  partitionWallBounds?: { readonly earliest: Date; readonly latest: Date },
): readonly DagRunInfo[] {
  assertDagRunTypeAllowed(definition.dagId, definition.allowedRunTypes, 'backfill');
  validateBackfillDependencies(definition, runBackwards, reprocessBehavior);
  validateDate(fromDate, 'fromDate');
  validateDate(toDate, 'toDate');
  validateDate(now, 'now');
  if (fromDate.getTime() > toDate.getTime()) {
    throw new RangeError('Backfill fromDate must be at or before toDate.');
  }
  if (fromDate.getTime() >= now.getTime() && toDate.getTime() >= now.getTime()) {
    throw new RangeError('Backfill cannot be executed for future dates.');
  }

  const timetableDefinition = getTimetableDefinition(definition);
  const timetable = deserializeTimetable(timetableDefinition, definition.assetScheduleDefinition);
  if (timetable === null || !timetable.periodic) {
    throw new TypeError('Backfills require a time-based DAG schedule.');
  }

  if (timetable.partitioned === true) {
    if (timetable.iterPartitionRunInfos === undefined) {
      throw new TypeError('Partitioned backfills require a partition iterator.');
    }
    const bounds = timetable instanceof CronPartitionTimetable && partitionWallBounds !== undefined
      ? partitionWallBounds : { earliest: fromDate, latest: toDate };
    validateDate(bounds.earliest, 'partitionWallBounds.earliest');
    validateDate(bounds.latest, 'partitionWallBounds.latest');
    const runs: DagRunInfo[] = [];
    const partitions = new Set<string>();
    for (const info of timetable.iterPartitionRunInfos(bounds.earliest, bounds.latest)) {
      validateRunInfo(info);
      if (info.partitionKey == null) throw new TypeError('A partitioned backfill requires partition keys.');
      const identity = info.partitionDate == null ? `key:${info.partitionKey}` : `date:${info.partitionDate.toISOString()}`;
      if (partitions.has(identity)) throw new Error('Partition timetable returned a duplicate partition.');
      partitions.add(identity);
      runs.push(info);
    }
    if (runBackwards) runs.reverse();
    return Object.freeze(runs);
  }

  const scheduleStart = timetableDefinition?.type === 'custom'
    ? getScheduleBounds(definition).earliest
    : definition.startDate === null ? null : new Date(definition.startDate);
  const window = logicalDateRestriction(
    timetable, fromDate, toDate, now,
    scheduleStart !== null && scheduleStart <= fromDate ? scheduleStart : null, getScheduleBounds(definition).latest,
  );
  if (window === null) return Object.freeze([]);
  const endsAtRunAfter = timetable instanceof CronTriggerTimetable ||
    timetable instanceof MultipleCronTriggerTimetable || timetable instanceof CronDataIntervalTimetable ||
    timetable instanceof DeltaTriggerTimetable || timetable instanceof DeltaDataIntervalTimetable;
  const restriction = endsAtRunAfter && window.latest !== null
    ? { ...window, latest: new Date(Math.min(window.latest.getTime(), now.getTime())) } : window;
  if (restriction.earliest !== null && restriction.latest !== null && restriction.earliest > restriction.latest) {
    return Object.freeze([]);
  }

  const runs: DagRunInfo[] = [];
  const logicalDates = new Set<number>();
  let cursor: DagRunInfo | null = null;
  while (true) {
    const next = nextTimetableRunInfo(timetable, cursor, restriction);
    if (next === null) {
      break;
    }
    if (cursor !== null && next.runAfter.getTime() <= cursor.runAfter.getTime()) {
      throw new Error('Backfill timetable did not advance beyond the previous run.');
    }
    if (timetableDefinition?.type === 'custom' && next.logicalDate !== null && next.logicalDate > toDate) break;
    if (next.logicalDate !== null && next.dataInterval.end.getTime() < now.getTime() &&
        next.logicalDate.getTime() >= fromDate.getTime() && next.logicalDate.getTime() <= toDate.getTime() &&
        !logicalDates.has(next.logicalDate.getTime())) {
      runs.push(next);
      logicalDates.add(next.logicalDate.getTime());
    }
    cursor = next;
  }

  if (runBackwards) {
    runs.reverse();
  }
  return Object.freeze(runs);
}

export function logicalDateRestriction(
  timetable: Timetable, from: Date, to: Date, now: Date, scheduleStart: Date | null, scheduleEnd: Date | null,
): TimeRestriction | null {
  const dagStart = scheduleStart?.getTime() ?? null;
  const dagEnd = scheduleEnd?.getTime() ?? null;
  let earliest = from.getTime();
  let latest = to.getTime();
  if (timetable instanceof CronTriggerTimetable || timetable instanceof MultipleCronTriggerTimetable) {
    earliest = cronIntervalRunAfterBound(from, timetable.interval, false);
    latest = cronIntervalRunAfterBound(to, timetable.interval, true);
  } else if (timetable instanceof DeltaTriggerTimetable) {
    const [minimum, maximum] = durationBounds(timetable.interval);
    earliest += minimum;
    latest += maximum;
    if (timetable.delta.type === 'elapsed' && dagStart !== null) {
      earliest = nextElapsedBoundary(dagStart, earliest, timetable.delta.milliseconds);
    } else if (dagStart !== null) {
      earliest = Math.min(earliest, dagStart);
    }
  } else if (timetable instanceof DeltaDataIntervalTimetable) {
    if (timetable.delta.type === 'elapsed' && dagStart !== null) {
      earliest = nextElapsedBoundary(dagStart, earliest, timetable.delta.milliseconds);
    } else if (dagStart !== null) {
      earliest = Math.min(earliest, dagStart);
    }
  } else if ('timetableType' in timetable) {
    if (dagStart !== null && dagStart > to.getTime()) return null;
    earliest = dagStart ?? earliest;
  }
  earliest = Math.max(earliest, dagStart ?? -MAX_DATE_MS, -MAX_DATE_MS);
  latest = Math.min(latest, dagEnd ?? MAX_DATE_MS, MAX_DATE_MS);
  if (earliest > latest) return null;
  return Object.freeze({ earliest: new Date(earliest), latest: new Date(latest), catchup: true, now });
}

function cronIntervalRunAfterBound(date: Date, interval: DeltaDurationDefinition, upper: boolean): number {
  if (interval.type === 'elapsed') return date.getTime() + interval.milliseconds;
  const targetTime = date.getTime() + interval.milliseconds;
  if (targetTime > MAX_DATE_MS) return upper ? MAX_DATE_MS : MAX_DATE_MS + 1;
  const target = new Date(targetTime);
  let result: Date;
  try {
    result = addDelta(target, { ...interval, milliseconds: 0 }, 'UTC');
  } catch (error) {
    if (error instanceof RangeError) return upper ? MAX_DATE_MS : MAX_DATE_MS + 1;
    throw error;
  }
  if (upper) {
    const lastDay = (value: Date): number => {
      const end = new Date(value);
      end.setUTCMonth(end.getUTCMonth() + 1, 0);
      return end.getUTCDate();
    };
    const targetDay = target.getUTCDate();
    const resultLastDay = lastDay(result);
    // Month-end clamping can map several run dates to the same logical date.
    if (targetDay > resultLastDay) result.setUTCHours(23, 59, 59, 999);
    else if (targetDay === lastDay(target)) result.setUTCDate(resultLastDay);
  }
  return result.getTime();
}

function nextElapsedBoundary(anchor: number, target: number, step: number): number {
  return anchor + Math.max(0, Math.ceil((target - anchor) / step)) * step;
}

function durationBounds(duration: DeltaDurationDefinition): readonly [number, number] {
  if (duration.type === 'elapsed') return [duration.milliseconds, duration.milliseconds];
  const months = duration.years * 12 + duration.months;
  return [
    Math.max(0, months * 28 * DAY_MS + duration.milliseconds - 3 * DAY_MS),
    months * 31 * DAY_MS + duration.milliseconds + 3 * DAY_MS,
  ];
}

export function validateBackfillDependencies(
  definition: DAGDefinition, runBackwards: boolean, behavior: BackfillReprocessBehavior,
): void {
  if (!definition.tasks.some((task) => task.dependsOnPast)) return;
  if (runBackwards) {
    throw new RangeError('Backfill cannot run backwards when tasks depend on past runs.');
  }
  if (behavior === 'none') {
    throw new RangeError('Backfills with tasks that depend on past runs require failed or completed reprocessing.');
  }
}

function getTimetableDefinition(definition: DAGDefinition): TimetableDefinition | null {
  return definition.timetableDefinition ?? inferTimetableDefinition(
    definition.schedule,
    definition.scheduleDescription,
    definition.timezone,
  );
}

function validateDate(value: Date, name: string): void {
  if (!(value instanceof Date) || Number.isNaN(value.getTime())) {
    throw new TypeError(`${name} must be a valid Date.`);
  }
}
