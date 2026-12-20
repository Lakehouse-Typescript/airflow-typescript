import { CronExpressionParser } from 'cron-parser';
import { validatePartitionKey } from '../partition-key.js';
import { generatePartitionRunId } from './run-id.js';
import { addDelta, normalizeDeltaDuration } from './delta.js';
import { createDagRunInfo, validateTimeRestriction } from './types.js';
import type {
  DagRunInfo, DeltaDuration, DeltaDurationDefinition, TimeRestriction, Timetable, TimetableRunIdOptions,
} from './types.js';
import { CronScheduleExhaustedError } from '../error-definitions.js';


export { CronScheduleExhaustedError } from '../error-definitions.js';

export interface CronTimetableOptions {
  readonly timezone?: string;
}

export interface CronTriggerTimetableOptions extends CronTimetableOptions {
  readonly intervalMs?: number;
  readonly interval?: DeltaDuration;
  readonly runImmediately?: boolean | number | null;
}

export interface MultipleCronTriggerTimetableOptions extends CronTriggerTimetableOptions {}

export interface CronPartitionTimetableOptions extends CronTriggerTimetableOptions {
  readonly runOffset?: number;
  readonly keyFormat?: string;
}

const cronPresets: Readonly<Record<string, string>> = Object.freeze({
  '@yearly': '0 0 1 1 *',
  '@annually': '0 0 1 1 *',
  '@monthly': '0 0 1 * *',
  '@weekly': '0 0 * * 0',
  '@daily': '0 0 * * *',
  '@midnight': '0 0 * * *',
  '@hourly': '0 * * * *',
  '@quarterly': '0 0 1 */3 *',
});

export class CronTriggerTimetable implements Timetable {
  readonly description: string;
  readonly periodic = true;
  readonly expression: string;
  readonly timezone: string;
  readonly interval: DeltaDurationDefinition;
  readonly runImmediately: boolean | number | null;

  constructor(expression: string, options: CronTriggerTimetableOptions = {}) {
    this.expression = normalizeCronExpression(expression);
    this.timezone = options.timezone ?? 'UTC';
    validateTimezone(this.timezone);
    this.runImmediately = options.runImmediately === undefined ? false : options.runImmediately;

    if (options.interval !== undefined && options.intervalMs !== undefined) {
      throw new TypeError('Specify either interval or intervalMs for a cron timetable.');
    }
    if (options.intervalMs !== undefined && (!Number.isSafeInteger(options.intervalMs) || options.intervalMs < 0)) {
      throw new RangeError('Cron timetable intervalMs must be a non-negative safe integer.');
    }
    this.interval = normalizeDeltaDuration(options.interval ?? options.intervalMs ?? 0, 'interval', true);
    if (
      this.runImmediately !== null &&
      typeof this.runImmediately !== 'boolean' &&
      (!Number.isSafeInteger(this.runImmediately) || this.runImmediately < 0)
    ) {
      throw new RangeError('runImmediately must be a boolean, null, or a non-negative safe integer in milliseconds.');
    }

    try {
      parseCron(this.expression, new Date(0));
    } catch (error) {
      throw invalidCronExpression(expression, error);
    }

    this.description = `Cron trigger: ${expression}`;
  }

  get intervalMs(): number {
    return elapsedIntervalMs(this.interval);
  }

  protected intervalStart(runAfter: Date): Date {
    return addDelta(runAfter, this.interval, 'UTC', -1);
  }

  nextRunInfo(lastAutomatedRun: DagRunInfo | null, restriction: TimeRestriction): DagRunInfo | null {
    return this.#nextRunInfo(lastAutomatedRun, restriction);
  }

  #nextRunInfo(lastAutomatedRun: DagRunInfo | null, restriction: TimeRestriction): DagRunInfo | null {
    validateTimeRestriction(restriction);

    let nextStartTime: Date;
    const lastInterval = lastAutomatedRun?.dataInterval ?? null;
    if (lastAutomatedRun !== null && lastInterval === null) {
      throw new TypeError('Cron trigger scheduling requires a previous data interval.');
    }
    if (restriction.catchup) {
      if (lastInterval !== null) {
        nextStartTime = nextOccurrence(this.expression, lastInterval.end, this.timezone);
      } else if (restriction.earliest === null) {
        nextStartTime = this.#calculateFirstRun(restriction.now);
      } else {
        nextStartTime = alignToNext(this.expression, restriction.earliest, this.timezone);
      }
    } else {
      const previous = availableCronDate(() => alignToPrevious(this.expression, restriction.now, this.timezone));
      const candidates = previous === null ? [] : [previous];
      if (lastInterval !== null) {
        candidates.push(nextOccurrence(this.expression, lastInterval.end, this.timezone));
      } else if (restriction.earliest === null) {
        candidates.push(this.#calculateFirstRun(restriction.now));
      }
      if (restriction.earliest !== null) {
        candidates.push(alignToNext(this.expression, restriction.earliest, this.timezone));
      }
      if (candidates.length === 0) return null;
      nextStartTime = latestDate(candidates);
    }

    if (restriction.latest !== null && restriction.latest.getTime() < nextStartTime.getTime()) {
      return null;
    }

    return createDagRunInfo(this.intervalStart(nextStartTime), nextStartTime);
  }

  inferManualDataInterval(runAfter: Date): { readonly start: Date; readonly end: Date } {
    if (!(runAfter instanceof Date) || Number.isNaN(runAfter.getTime())) {
      throw new TypeError('Manual run time must be a valid Date.');
    }
    return Object.freeze({
      start: this.intervalStart(runAfter),
      end: new Date(runAfter),
    });
  }

  #calculateFirstRun(now: Date): Date {
    const pastRunTime = availableCronDate(() => alignToPrevious(this.expression, now, this.timezone));
    if (pastRunTime === null) return alignToNext(this.expression, now, this.timezone);
    if (this.runImmediately === true) {
      return pastRunTime;
    }

    const nextRunTime = availableCronDate(() => alignToNext(this.expression, now, this.timezone));
    if (nextRunTime === null) {
      const previous = availableCronDate(() => previousOccurrence(this.expression, pastRunTime, this.timezone));
      const buffer = typeof this.runImmediately === 'number' ? this.runImmediately
        : Math.max(previous === null ? 0 : (pastRunTime.getTime() - previous.getTime()) / 10, 5 * 60 * 1000);
      if (now.getTime() - pastRunTime.getTime() <= buffer) return pastRunTime;
      throw new CronScheduleExhaustedError();
    }
    const bufferMs =
      typeof this.runImmediately === 'number'
        ? this.runImmediately
        : Math.max((nextRunTime.getTime() - pastRunTime.getTime()) / 10, 5 * 60 * 1000);
    return now.getTime() - pastRunTime.getTime() <= bufferMs ? pastRunTime : nextRunTime;
  }
}

export class MultipleCronTriggerTimetable implements Timetable {
  readonly description: string;
  readonly periodic = true;
  readonly expressions: readonly string[];
  readonly timezone: string;
  readonly interval: DeltaDurationDefinition;
  readonly runImmediately: boolean | number | null;
  readonly #timetables: readonly CronTriggerTimetable[];

  constructor(expressions: readonly string[], options: MultipleCronTriggerTimetableOptions = {}) {
    if (!Array.isArray(expressions) || expressions.length === 0) {
      throw new TypeError('Multiple cron timetable requires at least one expression.');
    }
    const timetables = expressions.map((expression) => new CronTriggerTimetable(expression, options));
    const firstTimetable = timetables[0]!;
    this.expressions = Object.freeze(timetables.map((timetable) => timetable.expression));
    this.timezone = firstTimetable.timezone;
    this.interval = firstTimetable.interval;
    this.runImmediately = firstTimetable.runImmediately;
    this.#timetables = Object.freeze(timetables);
    this.description = timetables.map((timetable) => timetable.description).join(', ');
  }

  get intervalMs(): number {
    return elapsedIntervalMs(this.interval);
  }

  nextRunInfo(lastAutomatedRun: DagRunInfo | null, restriction: TimeRestriction): DagRunInfo | null {
    const candidates = this.#timetables
      .map((timetable) => {
        try {
          return timetable.nextRunInfo(lastAutomatedRun, restriction);
        } catch (error) {
          if (error instanceof CronScheduleExhaustedError) return null;
          throw error;
        }
      })
      .filter((runInfo): runInfo is DagRunInfo => runInfo !== null);
    if (candidates.length === 0) {
      return null;
    }
    return candidates.reduce((selected, candidate) => {
      const selectedTime = selected.runAfter.getTime();
      const candidateTime = candidate.runAfter.getTime();
      const selectedDue = !restriction.catchup && selectedTime <= restriction.now.getTime();
      const candidateDue = !restriction.catchup && candidateTime <= restriction.now.getTime();
      if (selectedDue !== candidateDue) return candidateDue ? candidate : selected;
      return (candidateDue ? candidateTime > selectedTime : candidateTime < selectedTime) ? candidate : selected;
    });
  }

  inferManualDataInterval(runAfter: Date): { readonly start: Date; readonly end: Date } {
    const intervals = this.#timetables.map((timetable) => timetable.inferManualDataInterval(runAfter));
    const earliest = intervals.reduce((selected, interval) =>
      interval.start.getTime() < selected.start.getTime() ? interval : selected,
    );
    return Object.freeze({ start: new Date(earliest.start), end: new Date(earliest.end) });
  }
}

export class CronPartitionTimetable extends CronTriggerTimetable {
  override readonly description: string;
  readonly partitioned = true;
  readonly runOffset: number;
  readonly keyFormat: string;

  constructor(expression: string, options: CronPartitionTimetableOptions = {}) {
    super(expression, options);
    this.runOffset = options.runOffset ?? 0;
    this.keyFormat = options.keyFormat ?? '%Y-%m-%dT%H:%M:%S';
    this.description = `Cron partitions: ${this.expression}`;
    if (!Number.isSafeInteger(this.runOffset) || Math.abs(this.runOffset) > 100_000) {
      throw new RangeError('Cron partition runOffset must be a safe integer from -100,000 through 100,000.');
    }
    validatePartitionKeyFormat(this.keyFormat);
  }

  generateRunId(options: TimetableRunIdOptions): string {
    return generatePartitionRunId(options);
  }

  override nextRunInfo(lastAutomatedRun: DagRunInfo | null, restriction: TimeRestriction): DagRunInfo | null {
    let previousRunAfter = lastAutomatedRun?.runAfter ?? null;
    if (lastAutomatedRun?.partitionDate != null && this.runOffset !== 0 &&
        lastAutomatedRun.runAfter.getTime() === lastAutomatedRun.partitionDate.getTime()) {
      // Backfills use the partition date as runAfter. Map it back to the cron cadence.
      const shifted = shiftCronOccurrenceWithinSchedule(
        this.expression, lastAutomatedRun.partitionDate, -this.runOffset, this.timezone,
      );
      previousRunAfter = shifted.remaining === 0 || this.runOffset < 0
        ? shifted.date : new Date(shifted.date.getTime() - 1);
    }
    const previousTick = previousRunAfter === null ? null : createDagRunInfo(previousRunAfter, previousRunAfter);
    let runInfo = super.nextRunInfo(previousTick, restriction);
    if (runInfo === null) {
      return null;
    }
    const shifted = shiftCronOccurrenceWithinSchedule(
      this.expression,
      runInfo.runAfter,
      this.runOffset,
      this.timezone,
    );
    if (shifted.remaining !== 0) {
      if (this.runOffset > 0) return null;
      const advanced = shiftCronOccurrenceWithinSchedule(
        this.expression, runInfo.runAfter, shifted.remaining, this.timezone,
      );
      if (advanced.remaining !== 0 ||
          (restriction.latest !== null && advanced.date.getTime() > restriction.latest.getTime())) return null;
      runInfo = createDagRunInfo(this.intervalStart(advanced.date), advanced.date);
    }
    const partitionDate = shifted.date;
    return this.#partitionRunInfo(runInfo.runAfter, partitionDate);
  }

  *iterPartitionRunInfos(earliest: Date, latest: Date): Iterable<DagRunInfo> {
    const localizedEarliest = resolveCronLocalDate(earliest, this.timezone);
    const localizedLatest = resolveCronLocalDate(latest, this.timezone);
    let current = availableCronDate(() => alignToNext(this.expression, localizedEarliest, this.timezone));
    while (current !== null && current.getTime() <= localizedLatest.getTime()) {
      yield this.#partitionRunInfo(current, current);
      const previous = current;
      current = availableCronDate(() => nextOccurrence(this.expression, previous, this.timezone));
    }
  }

  #partitionRunInfo(runAfter: Date, partitionDate: Date): DagRunInfo {
    const partitionKey = formatPartitionKey(partitionDate, this.keyFormat, this.timezone);
    validatePartitionKey(partitionKey);
    return Object.freeze({
      logicalDate: null,
      dataInterval: null,
      runAfter: new Date(runAfter),
      partitionKey,
      partitionDate: new Date(partitionDate),
    });
  }

  resolvePartitionDate(partitionKey: string | null): Date | null {
    if (partitionKey === null) {
      return null;
    }
    validatePartitionKey(partitionKey);
    const values = parsePartitionKey(partitionKey, this.keyFormat);
    const localDate = makeUtcDate(
      values.year ?? 1900,
      (values.month ?? 1) - 1,
      values.day ?? 1,
      values.hour ?? 0,
      values.minute ?? 0,
      values.second ?? 0,
      Math.floor((values.microsecond ?? 0) / 1000),
    );
    if (!isValidUtcDate(localDate, values)) {
      throw new TypeError('Invalid partition key "' + partitionKey + '".');
    }
    const partitionDate = values.offsetMs === undefined
      ? resolveLocalDate(localDate, this.timezone, this.keyFormat, partitionKey)
      : new Date(localDate.getTime() - values.offsetMs);
    if (formatPartitionKey(partitionDate, this.keyFormat, this.timezone) !== partitionKey) {
      throw new TypeError('Invalid partition key "' + partitionKey + '".');
    }
    return partitionDate;
  }
}

function elapsedIntervalMs(interval: DeltaDurationDefinition): number {
  if (interval.type !== 'elapsed') throw new RangeError('A calendar interval has no fixed millisecond duration.');
  return interval.milliseconds;
}

export class CronDataIntervalTimetable implements Timetable {
  readonly description: string;
  readonly periodic = true;
  readonly expression: string;
  readonly timezone: string;

  constructor(expression: string, options: CronTimetableOptions = {}) {
    this.expression = normalizeCronExpression(expression);
    this.timezone = options.timezone ?? 'UTC';
    validateTimezone(this.timezone);

    try {
      parseCron(this.expression, new Date(0));
    } catch (error) {
      throw invalidCronExpression(expression, error);
    }

    this.description = `Cron data intervals: ${expression}`;
  }

  nextRunInfo(lastAutomatedRun: DagRunInfo | null, restriction: TimeRestriction): DagRunInfo | null {
    return this.#nextRunInfo(lastAutomatedRun, restriction);
  }

  #nextRunInfo(lastAutomatedRun: DagRunInfo | null, restriction: TimeRestriction): DagRunInfo | null {
    validateTimeRestriction(restriction);

    let earliest = restriction.earliest;
    if (!restriction.catchup) {
      earliest = this.#skipToLatest(earliest, restriction.now);
    } else if (earliest !== null) {
      earliest = alignToNext(this.expression, earliest, this.timezone);
    }

    let start: Date;
    const lastInterval = lastAutomatedRun?.dataInterval ?? null;
    if (lastAutomatedRun !== null && lastInterval === null) {
      throw new TypeError('Cron data interval scheduling requires a previous data interval.');
    }
    if (lastInterval === null) {
      if (earliest === null) {
        return null;
      }
      start = earliest;
    } else {
      const alignedLastEnd = alignToPrevious(
        this.expression,
        lastInterval.end,
        this.timezone,
      );
      start = earliest === null ? alignedLastEnd : laterDate(alignedLastEnd, earliest);

      if (start.getTime() <= lastInterval.start.getTime()) {
        start = nextOccurrence(this.expression, start, this.timezone);
        if (start.getTime() <= lastInterval.start.getTime()) {
          throw new Error('Cron data interval timetable did not advance beyond the previous interval.');
        }
      }
    }

    if (restriction.latest !== null && start.getTime() > restriction.latest.getTime()) {
      return null;
    }

    return createDagRunInfo(start, nextOccurrence(this.expression, start, this.timezone));
  }

  inferManualDataInterval(runAfter: Date): { readonly start: Date; readonly end: Date } {
    if (!(runAfter instanceof Date) || Number.isNaN(runAfter.getTime())) {
      throw new TypeError('Manual run time must be a valid Date.');
    }
    const end = alignToPrevious(this.expression, runAfter, this.timezone);
    return Object.freeze({
      start: previousOccurrence(this.expression, end, this.timezone),
      end,
    });
  }

  #skipToLatest(earliest: Date | null, now: Date): Date {
    const lastStart = availableCronDate(() => previousOccurrence(this.expression, now, this.timezone));
    if (lastStart === null) {
      return alignToNext(this.expression, earliest ?? now, this.timezone);
    }
    const nextStart = availableCronDate(() => nextOccurrence(this.expression, lastStart, this.timezone));
    let latestStart: Date;

    if (nextStart === null) {
      latestStart = previousOccurrence(this.expression, lastStart, this.timezone);
    } else if (nextStart.getTime() === now.getTime()) {
      latestStart = lastStart;
    } else if (nextStart.getTime() > now.getTime()) {
      latestStart = previousOccurrence(this.expression, lastStart, this.timezone);
    } else {
      throw new Error('Cron timetable returned a schedule before its current boundary.');
    }

    return earliest === null ? latestStart : laterDate(latestStart, alignToNext(this.expression, earliest, this.timezone));
  }
}

export function normalizeCronExpression(expression: string): string {
  const trimmed = expression.trim();
  if (trimmed.length === 0) {
    throw new TypeError('Cron expression must not be empty.');
  }
  if (trimmed === '@once') {
    throw new TypeError('Use OnceTimetable for the @once schedule.');
  }
  if (trimmed === '@continuous') {
    throw new TypeError('Use a continuous scheduler for the @continuous schedule.');
  }
  return cronPresets[trimmed] ?? trimmed;
}

function validateTimezone(timezone: string): void {
  if (timezone.length === 0) {
    throw new TypeError('Cron timetable timezone must not be empty.');
  }
  try {
    new Intl.DateTimeFormat('en-US', { timeZone: timezone }).resolvedOptions();
  } catch (error) {
    const message = error instanceof Error ? error.message : String(error);
    throw new TypeError(`Invalid timetable timezone "${timezone}": ${message}`, { cause: error });
  }
}

function nextOccurrence(expression: string, current: Date, timezone: string): Date {
  return cronOccurrence(expression, current, timezone, 'next');
}

function previousOccurrence(expression: string, current: Date, timezone: string): Date {
  return cronOccurrence(expression, current, timezone, 'prev');
}

function alignToNext(expression: string, current: Date, timezone: string): Date {
  const next = availableCronDate(() => nextOccurrence(expression, current, timezone));
  if (next !== null) {
    const previous = availableCronDate(() => previousOccurrence(expression, next, timezone));
    return previous?.getTime() === current.getTime() ? new Date(current) : next;
  }
  const previous = availableCronDate(() => previousOccurrence(expression, new Date(current.getTime() + 1), timezone));
  if (previous?.getTime() === current.getTime()) return new Date(current);
  throw new CronScheduleExhaustedError();
}

function alignToPrevious(expression: string, current: Date, timezone: string): Date {
  const previous = availableCronDate(() => previousOccurrence(expression, current, timezone));
  if (previous === null) {
    const next = availableCronDate(() => nextOccurrence(expression, new Date(current.getTime() - 1), timezone));
    if (next?.getTime() === current.getTime()) return new Date(current);
    throw new CronScheduleExhaustedError();
  }
  const next = availableCronDate(() => nextOccurrence(expression, previous, timezone));
  return next?.getTime() === current.getTime() ? new Date(current) : previous;
}

function availableCronDate(getDate: () => Date): Date | null {
  try {
    return getDate();
  } catch (error) {
    if (error instanceof CronScheduleExhaustedError) return null;
    throw error;
  }
}

function parseCron(expression: string, current: Date): ReturnType<typeof CronExpressionParser.parse> {
  const branches = cronWeekdayBranches(expression);
  if (branches !== null) {
    const parsed = branches.map((branch) => parseCron(branch, current));
    return parsed[0]!;
  }
  const fields = expression.split(/\s+/);
  cronYears(expression);
  if (fields.length === 7) fields.pop();
  for (const [index, minimum, maximum] of [[0, 0, 59], [1, 0, 23], [2, 1, 31], [3, 1, 12], [5, 0, 59]] as const) {
    if (fields[index] !== undefined) {
      fields[index] = normalizeCronRanges(fields[index], minimum, maximum,
        index === 3 ? ['JAN', 'FEB', 'MAR', 'APR', 'MAY', 'JUN', 'JUL', 'AUG', 'SEP', 'OCT', 'NOV', 'DEC'] : []);
    }
  }
  if (fields[4] !== undefined) {
    fields[4] = normalizeCronWeekdays(fields[4]);
  }
  const nearest = nearestCronWeekday(expression);
  if (nearest !== null) {
    if (fields[4] !== undefined) {
      CronExpressionParser.parse(`0 0 * * ${fields[4]}`, { currentDate: current, tz: 'UTC' });
    }
    fields[2] = '*';
    fields[4] = '*';
  } else if (fields[4] !== undefined && (fields[4].includes('#') || /\dL$/i.test(fields[4]))) {
    CronExpressionParser.parse(`0 0 ${fields[2]} * *`, { currentDate: current, tz: 'UTC' });
    // Croniter applies ordinal weekdays to both day-selection branches.
    fields[2] = '*';
  }
  const parserExpression = fields.length === 6
    ? [fields[5], ...fields.slice(0, 5)].join(' ')
    : fields.join(' ');
  const options = { currentDate: current, tz: 'UTC' };
  const parsed = CronExpressionParser.parse(parserExpression, options);
  const fullDay = fields[2] !== undefined && fields[4]?.includes('*') === true && !fields[2].includes('L') &&
    parsed.fields.dayOfMonth.values.length === 31;
  const fullWeek = fields[4] !== undefined && fields[2]?.includes('*') === true && !/[#L]/i.test(fields[4]) &&
    parsed.fields.dayOfWeek.values.length === 7;
  if ((fullDay && fields[2] !== '*') || (fullWeek && fields[4] !== '*')) {
    if (fullDay) fields[2] = '*';
    if (fullWeek) fields[4] = '*';
    return CronExpressionParser.parse(
      fields.length === 6 ? [fields[5], ...fields.slice(0, 5)].join(' ') : fields.join(' '),
      options,
    );
  }
  return parsed;
}

function cronWeekdayBranches(expression: string): readonly string[] | null {
  const fields = expression.split(/\s+/);
  const weekdays = fields[4]?.split(',');
  if (weekdays === undefined || weekdays.length < 2 || !weekdays.some((day) => day.includes('#') || /^L\d$/i.test(day))) {
    return null;
  }
  if (weekdays.some((day) => !day.includes('#') && !/^L\d$/i.test(day))) {
    throw new TypeError('Cron weekday lists with ordinal weekdays must use ordinals for every entry.');
  }
  return weekdays.map((day) => {
    const branch = [...fields];
    branch[4] = day;
    return branch.join(' ');
  });
}

function cronYears(expression: string): readonly number[] | null {
  const fields = expression.split(/\s+/);
  if (fields.length !== 7) return null;
  const years = new Set<number>();
  for (const part of fields[6]!.split(',')) {
    const match = /^(\*|\d+)(?:-(\d+))?(?:\/(\d+))?$/.exec(part);
    if (match === null) throw new TypeError('Invalid cron year field.');
    let start = match[1] === '*' ? 1970 : Number(match[1]);
    let end = match[2] === undefined
      ? (match[1] === '*' || match[3] !== undefined ? 2099 : start)
      : Number(match[2]);
    const step = Number(match[3] ?? 1);
    if (start < 1970 || start > 2099 || end < 1970 || end > 2099 ||
      !Number.isSafeInteger(step) || step < 1 || (match[1] === '*' && match[2] !== undefined)) {
      throw new RangeError('Cron years must be between 1970 and 2099 with a positive step.');
    }
    if (start === end && match[2] !== undefined) {
      start = 1970;
      end = 2099;
    }
    const length = end >= start ? end - start + 1 : 2100 - start + end - 1970 + 1;
    for (let index = 0; index < length; index += step) years.add(1970 + (start - 1970 + index) % 130);
  }
  return years.size === 130 ? null : [...years].sort((left, right) => left - right);
}

function nearestCronWeekday(expression: string): number | null {
  const day = expression.split(/\s+/)[2];
  const match = day === undefined ? null : /^(?:(\d{1,2})W|W(\d{1,2}))$/i.exec(day);
  if (match === null) return null;
  const value = Number(match[1] ?? match[2]);
  if (value < 1 || value > 31) throw new RangeError('Nearest weekday must be between 1 and 31.');
  return value;
}

function nearestWeekdayInMonth(year: number, month: number, day: number): number {
  const lastDay = makeUtcDate(year, month + 1, 0, 0, 0, 0, 0).getUTCDate();
  const candidate = Math.min(day, lastDay);
  const weekday = makeUtcDate(year, month, candidate, 0, 0, 0, 0).getUTCDay();
  if (weekday === 6) return candidate === 1 ? 3 : candidate - 1;
  if (weekday === 0) return candidate === lastDay ? candidate - 2 : candidate + 1;
  return candidate;
}

function normalizeCronWeekdays(field: string): string {
  const normalized = field.split(',').map((part) => {
    const last = /^L([0-7])$/i.exec(part);
    if (last !== null) return `${Number(last[1]) % 7}L`;
    return normalizeCronRanges(part, 0, 6, ['SUN', 'MON', 'TUE', 'WED', 'THU', 'FRI', 'SAT'], true);
  });
  const parts = normalized.join(',').split(',').map((part) => {
    const names = ['SUN', 'MON', 'TUE', 'WED', 'THU', 'FRI', 'SAT'];
    const name = names.indexOf(part.toUpperCase());
    if (name >= 0) return String(name);
    if (/^[0-7]$/.test(part)) return String(Number(part) % 7);
    return part;
  });
  return [...new Set(parts)].join(',');
}

function normalizeCronRanges(
  field: string, minimum: number, maximum: number, names: readonly string[], sundayAlias = false,
): string {
  const value = (part: string): number => {
    const index = names.indexOf(part.toUpperCase());
    return index < 0 ? Number(part) : minimum + index;
  };
  return field.split(',').map((part) => {
    const stepped = /^([A-Za-z]{3}|\d+)\/(\d+)$/.exec(part);
    if (stepped !== null) {
      const start = value(stepped[1]!);
      if (Number.isInteger(start) && start >= minimum && start <= maximum + Number(sundayAlias)) {
        return normalizeCronRanges(`${start}-${maximum}/${stepped[2]}`, minimum, maximum, [], sundayAlias);
      }
    }
    const range = /^([A-Za-z]{3}|\d+)-([A-Za-z]{3}|\d+)(?:\/(\d+))?$/.exec(part);
    if (range === null) return part;
    const low = value(range[1]!);
    const high = value(range[2]!);
    const step = Number(range[3] ?? 1);
    if (!Number.isInteger(low) || !Number.isInteger(high) || low < minimum || high < minimum ||
      low > maximum + Number(sundayAlias) || high > maximum + Number(sundayAlias) ||
      !Number.isSafeInteger(step) || step < 1) return part;
    if (low < high && high <= maximum && !sundayAlias) return part;
    const values: number[] = [];
    if (low === high) {
      for (let item = minimum; item <= maximum; item += step) values.push(item);
    } else if (low < high) {
      for (let item = low; item <= high; item += step) values.push(item % 7);
    } else {
      for (let item = low; item <= maximum; item += step) values.push(item);
      // Match croniter's step handling across the end of a field.
      const last = values.at(-1);
      const skipped = last === undefined ? 0 : maximum - last;
      const offset = last !== undefined && last - minimum + step > maximum - minimum + 1 && skipped < step
        ? step - skipped : 0;
      for (let item = minimum + offset; item <= high; item += step) values.push(item);
    }
    return [...new Set(values)].join(',');
  }).join(',');
}

function cronOccurrence(expression: string, current: Date, timezone: string, direction: 'next' | 'prev'): Date {
  const branches = cronWeekdayBranches(expression);
  if (branches !== null) {
    const occurrences: number[] = [];
    for (const branch of branches) {
      try {
        occurrences.push(cronOccurrence(branch, current, timezone, direction).getTime());
      } catch (error) {
        if (!(error instanceof CronScheduleExhaustedError)) throw error;
      }
    }
    if (occurrences.length === 0) throw new CronScheduleExhaustedError();
    return new Date(direction === 'next' ? Math.min(...occurrences) : Math.max(...occurrences));
  }
  const local = new Date(current.getTime() + (timezone === 'UTC' ? 0 : getTimezoneOffset(current, timezone)));
  const parsed = parseCron(expression, local);
  const runsEveryHour = parsed.fields.hour.values.length === 24;
  const scheduled = cronWallOccurrence(expression, local, direction, parsed);
  if (timezone === 'UTC') return scheduled;

  // Hourly schedules apply the wall-clock delta to the current instant across DST changes.
  if (runsEveryHour) return new Date(current.getTime() + scheduled.getTime() - local.getTime());
  return resolveCronLocalDate(scheduled, timezone);
}

function cronWallOccurrence(
  expression: string,
  current: Date,
  direction: 'next' | 'prev',
  parsed = parseCron(expression, current),
): Date {
  const nearest = nearestCronWeekday(expression);
  const years = cronYears(expression);
  let scheduled = parsed[direction]().toDate();
  while (nearest !== null || years !== null) {
    const year = scheduled.getUTCFullYear();
    const month = scheduled.getUTCMonth();
    const day = scheduled.getUTCDate();
    if (years !== null && !years.includes(year)) {
      const targetYear = direction === 'next'
        ? years.find((candidate) => candidate > year)
        : [...years].reverse().find((candidate) => candidate < year);
      if (targetYear === undefined) throw new CronScheduleExhaustedError();
      const boundary = direction === 'next'
        ? makeUtcDate(targetYear, 0, 1, 0, 0, 0, 0).getTime() - 1
        : makeUtcDate(targetYear + 1, 0, 1, 0, 0, 0, 0).getTime();
      scheduled = parseCron(expression, new Date(boundary))[direction]().toDate();
      continue;
    }
    if (nearest === null) break;
    const target = nearestWeekdayInMonth(year, month, nearest);
    if (day === target) break;
    const boundary = direction === 'next'
      ? (day < target
        ? makeUtcDate(year, month, target, 0, 0, 0, 0)
        : makeUtcDate(year, month + 1, 1, 0, 0, 0, 0)).getTime() - 1
      : (day > target
        ? makeUtcDate(year, month, target + 1, 0, 0, 0, 0)
        : makeUtcDate(year, month, 1, 0, 0, 0, 0)).getTime();
    scheduled = parseCron(expression, new Date(boundary))[direction]().toDate();
  }
  return scheduled;
}

function latestDate(dates: readonly Date[]): Date {
  const latest = dates.reduce((best, current) => (current.getTime() > best.getTime() ? current : best));
  return new Date(latest);
}

function laterDate(left: Date, right: Date): Date {
  return left.getTime() >= right.getTime() ? new Date(left) : new Date(right);
}

function invalidCronExpression(expression: string, error: unknown): TypeError {
  const message = error instanceof Error ? error.message : String(error);
  return new TypeError(`Invalid cron expression "${expression}": ${message}`, { cause: error });
}

export function shiftCronOccurrenceWithinSchedule(
  expression: string, occurrence: Date, offset: number, timezone: string,
): { readonly date: Date; readonly remaining: number } {
  let shifted = new Date(occurrence);
  const step = offset < 0 ? -1 : 1;
  let remaining = Math.abs(offset);
  while (remaining > 0) {
    try {
      shifted = step > 0
        ? nextOccurrence(expression, shifted, timezone)
        : previousOccurrence(expression, shifted, timezone);
    } catch (error) {
      if (error instanceof CronScheduleExhaustedError) break;
      throw error;
    }
    remaining -= 1;
  }
  return { date: shifted, remaining };
}

function validatePartitionKeyFormat(format: string): void {
  if (typeof format !== 'string' || format.length === 0 || format.length > 256) {
    throw new TypeError('Cron partition keyFormat must be a non-empty string of at most 256 characters.');
  }
  for (const match of format.matchAll(/%([A-Za-z%]?)/g)) {
    const token = match[1];
    if (token === undefined || token.length === 0 || !'YmdHMSfzZ%'.includes(token)) {
      throw new TypeError(`Unsupported cron partition key format token "${match[0]}".`);
    }
  }
}

function formatPartitionKey(date: Date, format: string, timezone: string): string {
  const values = new Map(
    new Intl.DateTimeFormat('en-US', {
      timeZone: timezone,
      year: 'numeric',
      month: '2-digit',
      day: '2-digit',
      hour: '2-digit',
      minute: '2-digit',
      second: '2-digit',
      hourCycle: 'h23',
    })
      .formatToParts(date)
      .map((part) => [part.type, part.value]),
  );
  const offsetMs = getTimezoneOffset(date, timezone);
  const offsetSeconds = Math.abs(offsetMs) / 1000;
  const offsetHours = Math.floor(offsetSeconds / 3600);
  const offsetMinutes = Math.floor(offsetSeconds / 60) % 60;
  const offsetRemainder = offsetSeconds % 60;
  const offset = `${offsetMs < 0 ? '-' : '+'}${String(offsetHours).padStart(2, '0')}` +
    `${String(offsetMinutes).padStart(2, '0')}${offsetRemainder === 0 ? '' : String(offsetRemainder).padStart(2, '0')}`;
  const zoneName = new Intl.DateTimeFormat('en-US', {
    timeZone: timezone,
    timeZoneName: 'short',
  }).formatToParts(date).find((part) => part.type === 'timeZoneName')?.value ?? timezone;
  const tokens: Readonly<Record<string, string>> = {
    Y: values.get('year') ?? '0000',
    m: values.get('month') ?? '00',
    d: values.get('day') ?? '00',
    H: values.get('hour') ?? '00',
    M: values.get('minute') ?? '00',
    S: values.get('second') ?? '00',
    f: `${String(date.getUTCMilliseconds()).padStart(3, '0')}000`,
    z: offset,
    Z: zoneName,
    '%': '%',
  };
  return format.replace(/%([A-Za-z%])/g, (_token, token: string) => tokens[token] ?? '');
}

interface ParsedPartitionKey {
  readonly year?: number;
  readonly month?: number;
  readonly day?: number;
  readonly hour?: number;
  readonly minute?: number;
  readonly second?: number;
  readonly microsecond?: number;
  readonly offsetMs?: number;
}

function parsePartitionKey(partitionKey: string, format: string): ParsedPartitionKey {
  const tokens: string[] = [];
  let pattern = '^';
  for (let index = 0; index < format.length; index += 1) {
    const character = format[index]!;
    if (character !== '%') {
      pattern += escapeRegExp(character);
      continue;
    }
    const token = format[++index];
    if (token === undefined) {
      throw new TypeError('Cron partition key format ends with an incomplete token.');
    }
    if (token === '%') {
      pattern += '%';
      continue;
    }
    tokens.push(token);
    pattern += token === 'Z' ? '(.+?)' : token === 'z' ? '([+-]\\d{4}(?:\\d{2})?)' : token === 'f' ? '(\\d{6})' : '(\\d{2,4})';
  }
  const match = new RegExp(pattern + '$').exec(partitionKey);
  if (match === null) {
    throw new TypeError('Invalid partition key "' + partitionKey + '".');
  }
  const fields: Record<string, string> = {};
  tokens.forEach((token, index) => {
    const value = match[index + 1];
    if (value === undefined || (fields[token] !== undefined && fields[token] !== value)) {
      throw new TypeError('Invalid partition key "' + partitionKey + '".');
    }
    fields[token] = value;
  });

  let offset: number | undefined;
  if (fields.z !== undefined) {
    const offsetMatch = /^([+-])(\d{2})(\d{2})(\d{2})?$/.exec(fields.z);
    if (offsetMatch === null) {
      throw new TypeError('Invalid partition key "' + partitionKey + '".');
    }
    const hours = Number(offsetMatch[2]);
    const minutes = Number(offsetMatch[3]);
    const seconds = Number(offsetMatch[4] ?? 0);
    if (hours > 23 || minutes > 59 || seconds > 59) {
      throw new TypeError('Invalid partition key "' + partitionKey + '".');
    }
    offset = (offsetMatch[1] === '+' ? 1 : -1) * ((hours * 60 + minutes) * 60 + seconds) * 1000;
  }
  return Object.freeze({
    ...(fields.Y === undefined ? {} : { year: Number(fields.Y) }),
    ...(fields.m === undefined ? {} : { month: Number(fields.m) }),
    ...(fields.d === undefined ? {} : { day: Number(fields.d) }),
    ...(fields.H === undefined ? {} : { hour: Number(fields.H) }),
    ...(fields.M === undefined ? {} : { minute: Number(fields.M) }),
    ...(fields.S === undefined ? {} : { second: Number(fields.S) }),
    ...(fields.f === undefined ? {} : { microsecond: Number(fields.f) }),
    ...(offset === undefined ? {} : { offsetMs: offset }),
  });
}

function escapeRegExp(value: string): string {
  const specialCharacters = new Set(['.', '*', '+', '?', '^', '$', '(', ')', '|', '[', ']', '\\', '{', '}']);
  return [...value].map((character) =>
    specialCharacters.has(character) ? '\\' + character : character,
  ).join('');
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
  const value = new Date(0);
  value.setUTCFullYear(year, monthIndex, day);
  value.setUTCHours(hour, minute, second, millisecond);
  return value;
}

function isValidUtcDate(value: Date, fields: ParsedPartitionKey): boolean {
  return (fields.year === undefined || value.getUTCFullYear() === fields.year) &&
    (fields.month === undefined || value.getUTCMonth() + 1 === fields.month) &&
    (fields.day === undefined || value.getUTCDate() === fields.day) &&
    (fields.hour === undefined || value.getUTCHours() === fields.hour) &&
    (fields.minute === undefined || value.getUTCMinutes() === fields.minute) &&
    (fields.second === undefined || value.getUTCSeconds() === fields.second);
}

function resolveLocalDate(localDate: Date, timezone: string, format: string, partitionKey: string): Date {
  const candidates = localDateCandidates(localDate, timezone)
    .filter((candidate) => formatPartitionKey(candidate, format, timezone) === partitionKey);
  if (candidates.length === 0) {
    throw new TypeError('Partition key describes a local time that does not exist in the timetable timezone.');
  }
  return candidates[candidates.length - 1]!;
}

function localDateCandidates(localDate: Date, timezone: string): Date[] {
  const target = localDate.getTime();
  const offsets = new Set([
    getTimezoneOffset(new Date(target - 86_400_000), timezone),
    getTimezoneOffset(new Date(target), timezone),
    getTimezoneOffset(new Date(target + 86_400_000), timezone),
  ]);
  return [...offsets]
    .map((offset) => new Date(target - offset))
    .filter((candidate) => candidate.getTime() + getTimezoneOffset(candidate, timezone) === target)
    .sort((left, right) => left.getTime() - right.getTime());
}

function resolveCronLocalDate(localDate: Date, timezone: string): Date {
  const target = localDate.getTime();
  const offsets = new Set([-2, 0, 2].map((days) =>
    getTimezoneOffset(new Date(target + days * 86_400_000), timezone)));
  const candidates = [...offsets].map((offset) => {
    const instant = target - offset;
    const wallTime = instant + getTimezoneOffset(new Date(instant), timezone);
    return { instant, difference: wallTime - target };
  });
  const matching = candidates.filter((candidate) => candidate.difference === 0);
  if (matching.length > 0) return new Date(Math.max(...matching.map((candidate) => candidate.instant)));
  const forward = candidates.filter((candidate) => candidate.difference > 0)
    .sort((left, right) => left.difference - right.difference);
  if (forward[0] === undefined) throw new RangeError('Unable to resolve the cron schedule timezone.');
  return new Date(forward[0].instant);
}

const timezoneFormatters = new Map<string, Intl.DateTimeFormat>();

function getTimezoneOffset(value: Date, timezone: string): number {
  let formatter = timezoneFormatters.get(timezone);
  if (formatter === undefined) {
    formatter = new Intl.DateTimeFormat('en-CA', {
      timeZone: timezone, year: 'numeric', month: '2-digit', day: '2-digit',
      hour: '2-digit', minute: '2-digit', second: '2-digit', hourCycle: 'h23',
    });
    timezoneFormatters.set(timezone, formatter);
  }
  const parts = formatter.formatToParts(value);
  const values = new Map(parts.map((part) => [part.type, part.value]));
  const local = makeUtcDate(
    Number(values.get('year')),
    Number(values.get('month')) - 1,
    Number(values.get('day')),
    Number(values.get('hour')),
    Number(values.get('minute')),
    Number(values.get('second')),
    value.getUTCMilliseconds(),
  );
  return local.getTime() - value.getTime();
}

