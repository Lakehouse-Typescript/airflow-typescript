import type { AssetSchedule as AssetScheduleInput } from '../assets.js';
import type { PartitionMapperDefinition } from '../partition-mappers/base.js';
import type { JsonValue } from '../triggers.js';
import type { DagRunType } from '../types.js';

export interface DataInterval {
  readonly start: Date;
  readonly end: Date;
}

export type DagRunInfo = {
  readonly runAfter: Date;
  readonly partitionKey?: string | null;
  readonly partitionDate?: Date | null;
} & (
  | { readonly logicalDate: Date; readonly dataInterval: DataInterval }
  | { readonly logicalDate: null; readonly dataInterval: null }
);

export interface TimeRestriction {
  readonly earliest: Date | null;
  readonly latest: Date | null;
  readonly catchup: boolean;
  readonly now: Date;
}

export interface TimetableRunIdOptions {
  readonly runType: DagRunType;
  readonly runAfter: Date;
  readonly dataInterval: DataInterval | null;
  readonly partitionKey: string | null;
}

export interface Timetable {
  readonly description: string;
  readonly periodic: boolean;
  readonly activeRunsLimit?: number;
  readonly partitioned?: boolean;
  readonly partitionedAtRuntime?: boolean;
  nextRunInfo(lastAutomatedRun: DagRunInfo | null, restriction: TimeRestriction): DagRunInfo | null;
  generateRunId?(options: TimetableRunIdOptions): string;
  iterPartitionRunInfos?(earliest: Date, latest: Date): Iterable<DagRunInfo>;
  inferManualDataInterval?(runAfter: Date): DataInterval;
  resolvePartitionDate?(partitionKey: string | null): Date | null;
}

export interface CalendarDelta {
  readonly years?: number;
  readonly months?: number;
  readonly weeks?: number;
  readonly days?: number;
  readonly hours?: number;
  readonly minutes?: number;
  readonly seconds?: number;
  readonly milliseconds?: number;
}

export type DeltaDuration = number | CalendarDelta;

export type DeltaDurationDefinition =
  | { readonly type: 'elapsed'; readonly milliseconds: number }
  | { readonly type: 'calendar'; readonly years: number; readonly months: number; readonly milliseconds: number };

export type CronTriggerIntervalDefinition =
  | { readonly intervalMs: number; readonly interval?: never }
  | { readonly intervalMs: null; readonly interval: Extract<DeltaDurationDefinition, { readonly type: 'calendar' }> };

export type TimetableDefinition =
  | { readonly type: 'custom'; readonly name: string; readonly data: Readonly<Record<string, JsonValue>> }
  | {
      readonly type: 'events';
      readonly eventDates: readonly string[];
      readonly restrictToEvents: boolean;
      readonly description: string;
    }
  | ({
      readonly type: 'multiple_cron_trigger';
      readonly expressions: readonly string[];
      readonly timezone: string;
      readonly runImmediately: boolean | number | null;
    } & CronTriggerIntervalDefinition)
  | ({
      readonly type: 'cron_trigger';
      readonly expression: string;
      readonly timezone: string;
      readonly runImmediately: boolean | number | null;
    } & CronTriggerIntervalDefinition)
  | {
      readonly type: 'cron_data_interval';
      readonly expression: string;
      readonly timezone: string;
    }
  | ({
      readonly type: 'cron_partition';
      readonly expression: string;
      readonly timezone: string;
      readonly runImmediately: boolean | number | null;
      readonly runOffset: number;
      readonly keyFormat: string;
    } & CronTriggerIntervalDefinition)
  | {
      readonly type: 'delta_trigger';
      readonly delta: DeltaDurationDefinition;
      readonly interval: DeltaDurationDefinition;
      readonly timezone: string;
    }
  | {
      readonly type: 'delta_data_interval';
      readonly delta: DeltaDurationDefinition;
      readonly timezone: string;
    }
  | { readonly type: 'partitioned_at_runtime' }
  | {
      readonly type: 'partitioned_asset';
      readonly defaultPartitionMapper: PartitionMapperDefinition;
      readonly partitionMapperConfig: Readonly<Record<string, PartitionMapperDefinition>>;
      readonly batchAssetEvents: boolean;
    }
  | { readonly type: 'once' }
  | { readonly type: 'continuous' };

export type AssetTimeScheduleMode = 'or' | 'and';

export interface AssetTimeScheduleInput {
  readonly mode: AssetTimeScheduleMode;
  readonly timetable: Timetable;
  readonly assets: AssetScheduleInput;
}

export type DAGSchedule = string | Timetable | AssetScheduleInput | AssetTimeScheduleInput | null;

export function createDagRunInfo(start: Date, end: Date): DagRunInfo {
  const dataIntervalStart = new Date(start);
  const dataIntervalEnd = new Date(end);
  return Object.freeze({
    logicalDate: new Date(dataIntervalStart),
    dataInterval: Object.freeze({ start: dataIntervalStart, end: dataIntervalEnd }),
    runAfter: new Date(dataIntervalEnd),
  });
}

export function validateTimeRestriction(restriction: TimeRestriction): void {
  for (const [name, value] of [
    ['earliest', restriction.earliest],
    ['latest', restriction.latest],
    ['now', restriction.now],
  ] as const) {
    if (value === null && name !== 'now') continue;
    if (!(value instanceof Date) || Number.isNaN(value.getTime())) {
      throw new TypeError(`Timetable restriction ${name} must be a valid date.`);
    }
  }
  if (restriction.earliest !== null && restriction.latest !== null) {
    if (restriction.earliest.getTime() > restriction.latest.getTime()) {
      throw new RangeError('Timetable restriction earliest must not be after latest.');
    }
  }
}

