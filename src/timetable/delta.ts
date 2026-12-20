import { createDagRunInfo, validateTimeRestriction } from './types.js';
import type {
  CalendarDelta,
  DeltaDuration,
  DeltaDurationDefinition,
  DagRunInfo,
  TimeRestriction,
  Timetable,
} from './types.js';

const MILLISECONDS_PER_SECOND = 1_000;
const MILLISECONDS_PER_MINUTE = 60 * MILLISECONDS_PER_SECOND;
const MILLISECONDS_PER_HOUR = 60 * MILLISECONDS_PER_MINUTE;
const MILLISECONDS_PER_DAY = 24 * MILLISECONDS_PER_HOUR;
const MAX_CALENDAR_BOUNDARY_STEPS = 100_000;

const calendarDeltaFields = new Set([
  'years', 'months', 'weeks', 'days', 'hours', 'minutes', 'seconds', 'milliseconds',
]);

export interface DeltaTimetableOptions {
  readonly timezone?: string;
}

export interface DeltaTriggerTimetableOptions extends DeltaTimetableOptions {
  readonly interval?: DeltaDuration;
}

export class DeltaTriggerTimetable implements Timetable {
  readonly description: string;
  readonly periodic = true;
  readonly timezone: string;
  readonly delta: DeltaDurationDefinition;
  readonly interval: DeltaDurationDefinition;

  constructor(delta: DeltaDuration, options: DeltaTriggerTimetableOptions = {}) {
    this.timezone = options.timezone ?? 'UTC';
    validateTimezone(this.timezone);
    this.delta = normalizeDeltaDuration(delta, 'delta', false);
    this.interval = normalizeDeltaDuration(options.interval ?? 0, 'interval', true);
    this.description = `Delta trigger: ${describeDelta(this.delta)}`;
  }

  nextRunInfo(lastAutomatedRun: DagRunInfo | null, restriction: TimeRestriction): DagRunInfo | null {
    validateTimeRestriction(restriction);
    const lastInterval = lastAutomatedRun?.dataInterval ?? null;
    if (lastAutomatedRun !== null && lastInterval === null) {
      throw new TypeError('Delta trigger scheduling requires a previous data interval.');
    }

    let nextRunAfter: Date;
    if (restriction.catchup) {
      if (lastInterval !== null) {
        nextRunAfter = addDelta(lastInterval.end, this.delta, this.timezone);
      } else {
        nextRunAfter = new Date(restriction.earliest ?? restriction.now);
      }
    } else {
      const candidates = [new Date(restriction.now)];
      if (lastInterval !== null) {
        candidates.push(addDelta(lastInterval.end, this.delta, this.timezone));
      } else if (restriction.earliest === null) {
        candidates.push(new Date(restriction.now));
      }
      if (restriction.earliest !== null) {
        candidates.push(new Date(restriction.earliest));
      }
      nextRunAfter = latestDate(candidates);
    }

    if (restriction.latest !== null && restriction.latest.getTime() < nextRunAfter.getTime()) {
      return null;
    }
    return createDagRunInfo(addDelta(nextRunAfter, this.interval, this.timezone, -1), nextRunAfter);
  }

  inferManualDataInterval(runAfter: Date): { readonly start: Date; readonly end: Date } {
    validateDate(runAfter, 'Manual run time');
    return Object.freeze({
      start: addDelta(runAfter, this.interval, this.timezone, -1),
      end: new Date(runAfter),
    });
  }
}

export class DeltaDataIntervalTimetable implements Timetable {
  readonly description: string;
  readonly periodic = true;
  readonly timezone: string;
  readonly delta: DeltaDurationDefinition;
  #calendarBoundary: { readonly anchor: number; readonly time: number; readonly previous: number | null } | null = null;

  constructor(delta: DeltaDuration, options: DeltaTimetableOptions = {}) {
    this.timezone = options.timezone ?? 'UTC';
    validateTimezone(this.timezone);
    this.delta = normalizeDeltaDuration(delta, 'delta', false);
    this.description = `Delta data intervals: ${describeDelta(this.delta)}`;
  }

  nextRunInfo(lastAutomatedRun: DagRunInfo | null, restriction: TimeRestriction): DagRunInfo | null {
    validateTimeRestriction(restriction);
    const lastInterval = lastAutomatedRun?.dataInterval ?? null;
    if (lastAutomatedRun !== null && lastInterval === null) {
      throw new TypeError('Delta data interval scheduling requires a previous data interval.');
    }

    let earliest = restriction.earliest;
    if (!restriction.catchup) {
      earliest = this.#skipToLatest(earliest, restriction.now);
    }

    let start: Date;
    if (lastInterval === null) {
      if (earliest === null) {
        return null;
      }
      start = new Date(earliest);
    } else {
      start = earliest === null
        ? new Date(lastInterval.end)
        : latestDate([lastInterval.end, earliest]);
      if (start.getTime() <= lastInterval.start.getTime()) {
        start = addDelta(start, this.delta, this.timezone);
        if (start.getTime() <= lastInterval.start.getTime()) {
          throw new Error('Delta data interval timetable did not advance beyond the previous interval.');
        }
      }
    }

    if (restriction.latest !== null && start.getTime() > restriction.latest.getTime()) {
      return null;
    }
    return createDagRunInfo(start, addDelta(start, this.delta, this.timezone));
  }

  inferManualDataInterval(runAfter: Date): { readonly start: Date; readonly end: Date } {
    validateDate(runAfter, 'Manual run time');
    return Object.freeze({
      start: addDelta(runAfter, this.delta, this.timezone, -1),
      end: new Date(runAfter),
    });
  }

  #skipToLatest(earliest: Date | null, now: Date): Date {
    if (this.delta.type === 'elapsed') {
      const boundary = Math.floor(now.getTime() / this.delta.milliseconds) * this.delta.milliseconds;
      const latestStart = new Date(boundary - this.delta.milliseconds);
      return earliest === null ? latestStart : latestDate([latestStart, earliest]);
    }

    if (earliest !== null && earliest.getTime() > now.getTime()) {
      return new Date(earliest);
    }
    const anchor = earliest ?? now;
    const cached = this.#calendarBoundary;
    const reusable = cached !== null && cached.anchor === anchor.getTime() && cached.time <= now.getTime()
      ? cached
      : null;
    const boundary = floorCalendarBoundary(
      now,
      reusable === null ? anchor : new Date(reusable.time),
      this.delta,
      this.timezone,
      reusable?.previous == null ? null : new Date(reusable.previous),
    );
    this.#calendarBoundary = {
      anchor: anchor.getTime(),
      time: boundary.time.getTime(),
      previous: boundary.previous?.getTime() ?? null,
    };
    const latestStart = boundary.previous ?? addDelta(boundary.time, this.delta, this.timezone, -1);
    return earliest === null ? latestStart : latestDate([latestStart, earliest]);
  }
}

export function normalizeDeltaDuration(
  value: DeltaDuration,
  name: string,
  allowZero: boolean,
): DeltaDurationDefinition {
  if (typeof value === 'number') {
    validateElapsedMilliseconds(value, name, allowZero);
    return Object.freeze({ type: 'elapsed', milliseconds: value });
  }
  if (typeof value !== 'object' || value === null || Array.isArray(value)) {
    throw new TypeError(`${name} must be a non-negative millisecond value or a delta duration object.`);
  }
  const entries = Object.entries(value as CalendarDelta);
  if (entries.some(([field]) => !calendarDeltaFields.has(field))) {
    throw new TypeError(`${name} contains an unsupported delta duration field.`);
  }
  const values: Record<string, number> = {};
  for (const [field, raw] of entries) {
    if (!Number.isSafeInteger(raw) || raw < 0) {
      throw new RangeError(`${name}.${field} must be a non-negative safe integer.`);
    }
    values[field] = raw;
  }
  const years = values.years ?? 0;
  const months = values.months ?? 0;
  const milliseconds = checkedMilliseconds(name, [
    [values.weeks ?? 0, 7 * MILLISECONDS_PER_DAY],
    [values.days ?? 0, MILLISECONDS_PER_DAY],
    [values.hours ?? 0, MILLISECONDS_PER_HOUR],
    [values.minutes ?? 0, MILLISECONDS_PER_MINUTE],
    [values.seconds ?? 0, MILLISECONDS_PER_SECOND],
    [values.milliseconds ?? 0, 1],
  ]);
  if (years === 0 && months === 0 && milliseconds === 0) {
    if (allowZero) {
      return Object.freeze({ type: 'elapsed', milliseconds: 0 });
    }
    throw new RangeError(`${name} must be greater than zero.`);
  }
  if (years === 0 && months === 0) {
    validateElapsedMilliseconds(milliseconds, name, allowZero);
    return Object.freeze({ type: 'elapsed', milliseconds });
  }
  if (!Number.isSafeInteger(years * 12 + months)) {
    throw new RangeError(`${name} calendar months must fit in a safe integer.`);
  }
  return Object.freeze({ type: 'calendar', years, months, milliseconds });
}

function validateElapsedMilliseconds(value: number, name: string, allowZero: boolean): void {
  if (!Number.isSafeInteger(value) || value < 0 || (!allowZero && value === 0)) {
    throw new RangeError(`${name} must be ${allowZero ? 'a non-negative' : 'a positive'} safe integer in milliseconds.`);
  }
  if (value > 8_640_000_000_000_000) {
    throw new RangeError(`${name} exceeds the supported JavaScript date range.`);
  }
}

function checkedMilliseconds(name: string, components: readonly (readonly [number, number])[]): number {
  let total = 0;
  for (const [count, multiplier] of components) {
    const component = count * multiplier;
    if (!Number.isSafeInteger(component) || !Number.isSafeInteger(total + component)) {
      throw new RangeError(`${name} exceeds the supported duration range.`);
    }
    total += component;
  }
  if (total > 8_640_000_000_000_000) {
    throw new RangeError(`${name} exceeds the supported JavaScript date range.`);
  }
  return total;
}

export function addDelta(
  date: Date,
  delta: DeltaDurationDefinition,
  timezone: string,
  direction: 1 | -1 = 1,
): Date {
  validateDate(date, 'Delta base time');
  if (delta.type === 'elapsed') {
    const result = new Date(date.getTime() + direction * delta.milliseconds);
    if (Number.isNaN(result.getTime())) {
      throw new RangeError('Delta timetable date arithmetic exceeded the supported JavaScript date range.');
    }
    return result;
  }

  let calendarResult = new Date(date);
  const monthDelta = direction * (delta.years * 12 + delta.months);
  if (monthDelta !== 0) {
    const local = getLocalDateParts(calendarResult, timezone);
    const absoluteMonth = local.year * 12 + local.month - 1 + monthDelta;
    const year = Math.floor(absoluteMonth / 12);
    const monthIndex = ((absoluteMonth % 12) + 12) % 12;
    const day = Math.min(local.day, daysInMonth(year, monthIndex));
    calendarResult = resolveLocalDate(
      makeUtcDate(year, monthIndex, day, local.hour, local.minute, local.second, local.millisecond),
      timezone,
    );
  }
  const result = new Date(calendarResult.getTime() + direction * delta.milliseconds);
  if (Number.isNaN(result.getTime())) {
    throw new RangeError('Delta timetable date arithmetic exceeded the supported JavaScript date range.');
  }
  return result;
}

function floorCalendarBoundary(
  now: Date,
  anchor: Date,
  delta: DeltaDurationDefinition,
  timezone: string,
  previous: Date | null,
): { readonly time: Date; readonly previous: Date | null } {
  let boundary = new Date(anchor);
  for (let step = 0; step < MAX_CALENDAR_BOUNDARY_STEPS; step += 1) {
    const next = addDelta(boundary, delta, timezone);
    if (next.getTime() <= boundary.getTime()) {
      throw new RangeError('Calendar delta must advance to a later boundary.');
    }
    if (next.getTime() > now.getTime()) {
      return { time: boundary, previous };
    }
    previous = boundary;
    boundary = next;
  }
  throw new RangeError('Calendar delta requires too many boundary steps from the DAG start date.');
}

function resolveLocalDate(localDate: Date, timezone: string): Date {
  if (timezone === 'UTC') return new Date(localDate);
  const target = localDate.getTime();
  const offsets = new Set<number>();
  for (const days of [-370, -7, -3, -2, -1, 0, 1, 2, 3, 7, 370]) {
    offsets.add(getTimezoneOffset(new Date(target + days * MILLISECONDS_PER_DAY), timezone));
  }
  const exact: Date[] = [];
  const after: { readonly localTime: number; readonly date: Date }[] = [];
  for (const offset of offsets) {
    const candidate = new Date(target - offset);
    const candidateLocalTime = localDateAsUtc(candidate, timezone);
    if (candidateLocalTime === target) {
      exact.push(candidate);
    } else if (candidateLocalTime > target) {
      after.push({ localTime: candidateLocalTime, date: candidate });
    }
  }
  exact.sort((left, right) => left.getTime() - right.getTime());
  if (exact[0] !== undefined) {
    return exact[0];
  }
  after.sort((left, right) => left.localTime - right.localTime || left.date.getTime() - right.date.getTime());
  if (after[0] !== undefined) {
    return after[0].date;
  }
  throw new RangeError(`Could not resolve a local time in timezone "${timezone}".`);
}

const timezoneFormatters = new Map<string, Intl.DateTimeFormat>();

function getLocalDateParts(date: Date, timezone: string): {
  readonly year: number;
  readonly month: number;
  readonly day: number;
  readonly hour: number;
  readonly minute: number;
  readonly second: number;
  readonly millisecond: number;
} {
  if (timezone === 'UTC') {
    return {
      year: date.getUTCFullYear(),
      month: date.getUTCMonth() + 1,
      day: date.getUTCDate(),
      hour: date.getUTCHours(),
      minute: date.getUTCMinutes(),
      second: date.getUTCSeconds(),
      millisecond: date.getUTCMilliseconds(),
    };
  }
  let formatter = timezoneFormatters.get(timezone);
  if (formatter === undefined) {
    formatter = new Intl.DateTimeFormat('en-CA', {
      timeZone: timezone,
      year: 'numeric',
      month: '2-digit',
      day: '2-digit',
      hour: '2-digit',
      minute: '2-digit',
      second: '2-digit',
      hourCycle: 'h23',
    });
    timezoneFormatters.set(timezone, formatter);
  }
  const values = new Map(formatter.formatToParts(date).map((part) => [part.type, part.value]));
  return {
    year: Number(values.get('year')),
    month: Number(values.get('month')),
    day: Number(values.get('day')),
    hour: Number(values.get('hour')),
    minute: Number(values.get('minute')),
    second: Number(values.get('second')),
    millisecond: date.getUTCMilliseconds(),
  };
}

function localDateAsUtc(date: Date, timezone: string): number {
  const local = getLocalDateParts(date, timezone);
  return makeUtcDate(
    local.year,
    local.month - 1,
    local.day,
    local.hour,
    local.minute,
    local.second,
    local.millisecond,
  ).getTime();
}

function getTimezoneOffset(date: Date, timezone: string): number {
  return localDateAsUtc(date, timezone) - date.getTime();
}

function makeUtcDate(
  year: number,
  monthIndex: number,
  day: number,
  hour: number,
  minute: number,
  second: number,
  millisecond: number,
): Date {
  const result = new Date(0);
  result.setUTCFullYear(year, monthIndex, day);
  result.setUTCHours(hour, minute, second, millisecond);
  return result;
}

function daysInMonth(year: number, monthIndex: number): number {
  const endOfMonth = makeUtcDate(year, monthIndex + 1, 0, 0, 0, 0, 0);
  return endOfMonth.getUTCDate();
}

function validateTimezone(timezone: string): void {
  if (typeof timezone !== 'string' || timezone.length === 0) {
    throw new TypeError('Delta timetable timezone must not be empty.');
  }
  try {
    new Intl.DateTimeFormat('en-US', { timeZone: timezone }).resolvedOptions();
  } catch (error) {
    const message = error instanceof Error ? error.message : String(error);
    throw new TypeError(`Invalid timetable timezone "${timezone}": ${message}`, { cause: error });
  }
}

function validateDate(value: Date, name: string): void {
  if (!(value instanceof Date) || Number.isNaN(value.getTime())) {
    throw new TypeError(`${name} must be a valid Date.`);
  }
}

function latestDate(values: readonly Date[]): Date {
  const latest = values.reduce((best, current) =>
    current.getTime() > best.getTime() ? current : best,
  );
  return new Date(latest);
}

function describeDelta(delta: DeltaDurationDefinition): string {
  if (delta.type === 'elapsed') {
    return `${delta.milliseconds}ms`;
  }
  return [
    delta.years === 0 ? '' : `${delta.years}y`,
    delta.months === 0 ? '' : `${delta.months}mo`,
    delta.milliseconds === 0 ? '' : `${delta.milliseconds}ms`,
  ].filter((part) => part.length > 0).join(' ');
}
