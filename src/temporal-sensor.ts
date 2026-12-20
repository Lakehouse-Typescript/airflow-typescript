import { getDefaultDeferrable, getDefaultSensorTimeoutMs } from './config.js';
import { durationMs } from './duration.js';
import { sensor } from './task.js';
import type { SensorOptions, Task } from './task.js';
import { getTaskDagRuntime } from './task-dag-runtime.js';
import { formatDate } from './templates.js';
import { timeTrigger, waitUntil } from './triggers.js';
import type { TaskContext } from './types.js';
import { parseZonedDate } from './zoned-date.js';

type TemporalSensorKind = 'dateTime' | 'time' | 'delta' | 'wait';

export interface TemporalSensorOptions extends Omit<SensorOptions, 'operatorName' | 'templateFields'> {
  readonly deferrable?: boolean;
}

export interface DateTimeSensorOptions extends TemporalSensorOptions {
  readonly targetTime?: string | Date;
}

export interface TimeSensorOptions extends TemporalSensorOptions {
  readonly targetTime?: string;
}

export interface TimeDeltaSensorOptions extends TemporalSensorOptions {
  readonly delta?: number | string;
}

export interface WaitSensorOptions extends TemporalSensorOptions {
  readonly timeToWait?: number | string;
}

const definitions = Object.freeze({
  dateTime: { name: 'DateTimeSensor', field: 'targetTime' },
  time: { name: 'TimeSensor', field: 'targetTime' },
  delta: { name: 'TimeDeltaSensor', field: 'delta' },
  wait: { name: 'WaitSensor', field: 'timeToWait' },
});

export function dateTimeSensor(taskId: string, options: DateTimeSensorOptions = {}): Task<boolean> {
  const { targetTime, ...settings } = options;
  if (targetTime !== undefined && typeof targetTime !== 'string' &&
      (!(targetTime instanceof Date) || !Number.isFinite(targetTime.getTime()))) {
    throw new TypeError('targetTime must be a timestamp string or a valid Date.');
  }
  return withTemporalInput(createTemporalSensor(taskId, 'dateTime', settings), 'targetTime',
    targetTime instanceof Date ? targetTime.toISOString() : targetTime);
}

export function timeSensor(taskId: string, options: TimeSensorOptions = {}): Task<boolean> {
  const { targetTime, ...settings } = options;
  return withTemporalInput(createTemporalSensor(taskId, 'time', settings), 'targetTime', targetTime);
}

export function timeDeltaSensor(taskId: string, options: TimeDeltaSensorOptions = {}): Task<boolean> {
  const { delta, ...settings } = options;
  return withTemporalInput(createTemporalSensor(taskId, 'delta', settings), 'delta', delta);
}

export function waitSensor(taskId: string, options: WaitSensorOptions = {}): Task<boolean> {
  const { timeToWait, ...settings } = options;
  return withTemporalInput(createTemporalSensor(taskId, 'wait', settings), 'timeToWait', timeToWait);
}

export function createTemporalSensor(
  taskId: string, kind: TemporalSensorKind, options: TemporalSensorOptions, timezone?: string,
): Task<boolean> {
  const { deferrable = getDefaultDeferrable(), ...sensorOptions } = options;
  if (typeof deferrable !== 'boolean') throw new TypeError('deferrable must be a boolean.');
  const useTrigger = deferrable && !sensorOptions.silentFail && !sensorOptions.neverFail && !sensorOptions.exponentialBackoff;
  const { name, field } = definitions[kind];
  return sensor(taskId, async (context, args) => {
    if (context.triggerEvent !== undefined) {
      const event = context.triggerEvent;
      if (event === null || typeof event !== 'object' || Array.isArray(event) ||
          !('triggeredAt' in event) || typeof event.triggeredAt !== 'string') {
        throw new Error('The temporal sensor received an unexpected trigger event.');
      }
      return true;
    }
    const zone = timezone ?? getTaskDagRuntime(context).timezone;
    const target = temporalTarget(kind, args[field], context, zone).getTime();
    if (Date.now() >= target) return true;
    const startedAt = context.taskInstance.startDate?.getTime() ?? Date.now();
    const timeout = sensorOptions.timeoutMs ?? getDefaultSensorTimeoutMs();
    const remaining = timeout - Math.max(0, Date.now() - startedAt);
    if (remaining < 1) return false;
    if (useTrigger) {
      return context.defer(timeTrigger(new Date(target)), {
        timeoutMs: remaining,
        timeoutError: {
          name: 'SensorTimeoutError',
          message: 'Sensor task "' + context.taskId + '" timed out after ' + timeout + 'ms.',
        },
      });
    }
    if (kind === 'wait') {
      await waitUntil(Math.min(target, Date.now() + remaining), context.signal ?? new AbortController().signal);
      return Date.now() >= target;
    }
    return false;
  }, { ...sensorOptions, operatorName: name, templateFields: [field] });
}

function withTemporalInput(task: Task<boolean>, field: string, value: string | number | undefined): Task<boolean> {
  return value === undefined ? task : task.partial({ [field]: value });
}

function temporalTarget(kind: TemporalSensorKind, value: unknown, context: TaskContext, timezone: string): Date {
  const started = context.taskInstance.startDate ?? new Date();
  if (kind === 'dateTime') return parseZonedDate(value, timezone, 'targetTime');
  if (kind === 'time') {
    if (typeof value !== 'string' || !/^(?:[01]\d|2[0-3]):[0-5]\d(?::[0-5]\d(?:\.\d{1,6})?)?$/u.test(value)) {
      throw new TypeError('targetTime must be a local time in HH:mm or HH:mm:ss format.');
    }
    return parseZonedDate(formatDate(started, false, timezone) + 'T' + value, timezone, 'targetTime');
  }
  const duration = temporalDuration(value, kind === 'delta' ? 'delta' : 'timeToWait');
  if (kind === 'wait' && duration < 0) throw new TypeError('timeToWait must be non-negative.');
  const base = kind === 'delta' ? context.dataIntervalEnd ?? context.dagRun.runAfter : started;
  const target = new Date(base.getTime() + duration);
  if (Number.isNaN(target.getTime())) throw new RangeError('The temporal sensor target is outside the supported date range.');
  return target;
}

function temporalDuration(value: unknown, name: string): number {
  if (typeof value === 'number' || (typeof value === 'string' && /^[+-]?\d+$/u.test(value))) {
    const milliseconds = Number(value) * 60_000;
    if (!Number.isSafeInteger(milliseconds)) throw new TypeError(name + ' must be a valid duration in minutes.');
    return milliseconds;
  }
  if (typeof value !== 'string') throw new TypeError(name + ' must be a duration or minutes.');
  const negative = value.startsWith('-');
  const duration = durationMs(negative || value.startsWith('+') ? value.slice(1) : value, name);
  return negative ? -duration : duration;
}
