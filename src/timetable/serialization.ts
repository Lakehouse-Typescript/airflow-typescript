import { CronDataIntervalTimetable, CronPartitionTimetable, CronTriggerTimetable, MultipleCronTriggerTimetable } from './cron.js';
import { DeltaDataIntervalTimetable, DeltaTriggerTimetable } from './delta.js';
import { EventsTimetable } from './events.js';
import type { CronTriggerIntervalDefinition, DeltaDuration, DeltaDurationDefinition, Timetable, TimetableDefinition } from './types.js';
import { ContinuousTimetable, OnceTimetable, PartitionedAtRuntime } from './simple.js';
import { PartitionedAssetTimetable } from '../asset-timetables.js';
import { deserializeAssetSchedule } from '../assets.js';
import type { AssetScheduleDefinition } from '../assets.js';
import { deserializePartitionMapper, serializePartitionMapper } from '../partition-mappers/base.js';
import { deserializeCustomTimetable, serializeCustomTimetable } from './custom.js';

export function serializeTimetable(timetable: Timetable | null): TimetableDefinition | null {
  if (timetable === null) {
    return null;
  }
  const custom = serializeCustomTimetable(timetable);
  if (custom !== null) return custom;
  if (timetable instanceof EventsTimetable) {
    return Object.freeze({
      type: 'events',
      eventDates: Object.freeze(timetable.eventDates.map((date) => date.toISOString())),
      restrictToEvents: timetable.restrictToEvents,
      description: timetable.description,
    });
  }
  if (timetable instanceof CronPartitionTimetable) {
    return Object.freeze({
      type: 'cron_partition',
      expression: timetable.expression,
      timezone: timetable.timezone,
      ...serializeCronInterval(timetable.interval),
      runImmediately: timetable.runImmediately,
      runOffset: timetable.runOffset,
      keyFormat: timetable.keyFormat,
    });
  }
  if (timetable instanceof MultipleCronTriggerTimetable) {
    return Object.freeze({
      type: 'multiple_cron_trigger',
      expressions: timetable.expressions,
      timezone: timetable.timezone,
      ...serializeCronInterval(timetable.interval),
      runImmediately: timetable.runImmediately,
    });
  }
  if (timetable instanceof CronTriggerTimetable) {
    return Object.freeze({
      type: 'cron_trigger',
      expression: timetable.expression,
      timezone: timetable.timezone,
      ...serializeCronInterval(timetable.interval),
      runImmediately: timetable.runImmediately,
    });
  }
  if (timetable instanceof CronDataIntervalTimetable) {
    return Object.freeze({
      type: 'cron_data_interval',
      expression: timetable.expression,
      timezone: timetable.timezone,
    });
  }
  if (timetable instanceof DeltaTriggerTimetable) {
    return Object.freeze({
      type: 'delta_trigger',
      delta: timetable.delta,
      interval: timetable.interval,
      timezone: timetable.timezone,
    });
  }
  if (timetable instanceof DeltaDataIntervalTimetable) {
    return Object.freeze({
      type: 'delta_data_interval',
      delta: timetable.delta,
      timezone: timetable.timezone,
    });
  }
  if (timetable instanceof OnceTimetable) {
    return Object.freeze({ type: 'once' });
  }
  if (timetable instanceof ContinuousTimetable) {
    return Object.freeze({ type: 'continuous' });
  }
  if (timetable instanceof PartitionedAtRuntime) {
    return Object.freeze({ type: 'partitioned_at_runtime' });
  }
  if (timetable instanceof PartitionedAssetTimetable) {
    return Object.freeze({
      type: 'partitioned_asset',
      defaultPartitionMapper: serializePartitionMapper(timetable.defaultPartitionMapper),
      partitionMapperConfig: Object.freeze(Object.fromEntries(
        Object.entries(timetable.partitionMapperConfig).map(([reference, mapper]) => [
          reference,
          serializePartitionMapper(mapper),
        ]),
      )),
      batchAssetEvents: timetable.batchAssetEvents,
    });
  }
  throw new TypeError('Custom timetables must define timetableType and serialize().');
}

export function deserializeTimetable(
  definition: TimetableDefinition | null,
  assetScheduleDefinition: AssetScheduleDefinition | null = null,
): Timetable | null {
  if (definition === null) {
    return null;
  }
  switch (definition.type) {
    case 'custom':
      return deserializeCustomTimetable(definition.name, definition.data);
    case 'events':
      return new EventsTimetable(definition.eventDates.map((date) => new Date(date)), {
        restrictToEvents: definition.restrictToEvents,
        presorted: true,
        description: definition.description,
      });
    case 'multiple_cron_trigger':
      return new MultipleCronTriggerTimetable(definition.expressions, {
        timezone: definition.timezone,
        ...restoreCronInterval(definition),
        runImmediately: definition.runImmediately,
      });
    case 'cron_partition':
      return new CronPartitionTimetable(definition.expression, {
        timezone: definition.timezone,
        ...restoreCronInterval(definition),
        runImmediately: definition.runImmediately,
        runOffset: definition.runOffset,
        keyFormat: definition.keyFormat,
      });
    case 'cron_trigger':
      return new CronTriggerTimetable(definition.expression, {
        timezone: definition.timezone,
        ...restoreCronInterval(definition),
        runImmediately: definition.runImmediately,
      });
    case 'cron_data_interval':
      return new CronDataIntervalTimetable(definition.expression, { timezone: definition.timezone });
    case 'delta_trigger':
      return new DeltaTriggerTimetable(restoreDeltaDuration(definition.delta), {
        interval: restoreDeltaDuration(definition.interval),
        timezone: definition.timezone,
      });
    case 'delta_data_interval':
      return new DeltaDataIntervalTimetable(restoreDeltaDuration(definition.delta), { timezone: definition.timezone });
    case 'once':
      return new OnceTimetable();
    case 'continuous':
      return new ContinuousTimetable();
    case 'partitioned_at_runtime':
      return new PartitionedAtRuntime();
    case 'partitioned_asset': {
      if (assetScheduleDefinition === null) {
        throw new TypeError('Partitioned asset timetable definitions require an asset schedule.');
      }
      return new PartitionedAssetTimetable({
        assets: deserializeAssetSchedule(assetScheduleDefinition),
        defaultPartitionMapper: deserializePartitionMapper(definition.defaultPartitionMapper),
        partitionMapperConfig: Object.fromEntries(Object.entries(definition.partitionMapperConfig).map(([key, mapper]) => [
          key,
          deserializePartitionMapper(mapper),
        ])),
        batchAssetEvents: definition.batchAssetEvents,
      });
    }
  }
}

function serializeCronInterval(interval: DeltaDurationDefinition): CronTriggerIntervalDefinition {
  return interval.type === 'elapsed'
    ? { intervalMs: interval.milliseconds }
    : { intervalMs: null, interval };
}

function restoreCronInterval(definition: CronTriggerIntervalDefinition):
  { readonly intervalMs: number } | { readonly interval: DeltaDuration } {
  return definition.intervalMs === null
    ? { interval: restoreDeltaDuration(definition.interval) }
    : { intervalMs: definition.intervalMs };
}

function restoreDeltaDuration(duration: DeltaDurationDefinition): DeltaDuration {
  switch (duration.type) {
    case 'elapsed':
      return duration.milliseconds;
    case 'calendar':
      return { years: duration.years, months: duration.months, milliseconds: duration.milliseconds };
    default:
      throw new TypeError('Unsupported stored delta duration.');
  }
}

export function inferTimetableDefinition(
  schedule: string | null,
  scheduleDescription: string | null,
  timezone: string,
): TimetableDefinition | null {
  if (schedule === '@once') {
    return Object.freeze({ type: 'once' });
  }
  if (schedule === '@continuous') {
    return Object.freeze({ type: 'continuous' });
  }
  if (schedule !== null) {
    return Object.freeze({
      type: 'cron_trigger',
      expression: schedule,
      timezone,
      intervalMs: 0,
      runImmediately: false,
    });
  }
  if (scheduleDescription?.startsWith('Cron data intervals: ')) {
    return Object.freeze({
      type: 'cron_data_interval',
      expression: scheduleDescription.slice('Cron data intervals: '.length),
      timezone,
    });
  }
  if (scheduleDescription?.startsWith('Cron trigger: ')) {
    return Object.freeze({
      type: 'cron_trigger',
      expression: scheduleDescription.slice('Cron trigger: '.length),
      timezone,
      intervalMs: 0,
      runImmediately: false,
    });
  }
  if (scheduleDescription === 'Once, as soon as possible') {
    return Object.freeze({ type: 'once' });
  }
  if (scheduleDescription === 'As frequently as possible, with one active run') {
    return Object.freeze({ type: 'continuous' });
  }
  return null;
}
