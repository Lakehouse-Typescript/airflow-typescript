import type {
  PartitionMapper,
  PartitionMapperDefinition,
  PartitionMapping,
  TemporalPartitionMapperDefinition,
  TemporalPartitionMapperType,
} from './base.js';
import { validatePartitionKey } from './base.js';

export interface TemporalPartitionMapperOptions {
  readonly timezone?: string;
  readonly inputFormat?: string;
  readonly outputFormat?: string;
  readonly maxDownstreamKeys?: number;
}

/** @internal */
export interface DateParts {
  readonly year: number;
  readonly month: number;
  readonly day: number;
  readonly hour: number;
  readonly minute: number;
  readonly second: number;
  readonly millisecond: number;
}

interface FormatCapture {
  readonly directive: string;
}

interface CompiledFormat {
  readonly expression: RegExp;
  readonly captures: readonly FormatCapture[];
}

const formatCache = new Map<string, CompiledFormat>();
const timezoneCache = new Set<string>();
const timezonePartsFormatters = new Map<string, Intl.DateTimeFormat>();
const timezoneNameFormatters = new Map<string, Intl.DateTimeFormat>();
const monthNames = Object.freeze(['January', 'February', 'March', 'April', 'May', 'June', 'July', 'August', 'September', 'October', 'November', 'December']);
const weekdayNames = Object.freeze(['Sunday', 'Monday', 'Tuesday', 'Wednesday', 'Thursday', 'Friday', 'Saturday']);
const compositeFormats: Readonly<Record<string, string>> = Object.freeze({
  D: '%m/%d/%y',
  F: '%Y-%m-%d',
  R: '%H:%M',
  T: '%H:%M:%S',
});

abstract class TemporalPartitionMapperBase implements PartitionMapper {
  readonly type: TemporalPartitionMapperType;
  readonly expectedDecodedType = 'date' as const;
  readonly requiresBatching = false;
  readonly timezone: string;
  readonly inputFormat: string;
  readonly outputFormat: string;
  readonly maxDownstreamKeys: number | null;

  protected constructor(
    type: TemporalPartitionMapperType,
    defaultOutputFormat: string,
    options: TemporalPartitionMapperOptions = {},
  ) {
    if (typeof options !== 'object' || options === null) {
      throw new TypeError('Temporal partition mapper options must be an object.');
    }
    this.type = type;
    this.timezone = options.timezone ?? 'UTC';
    this.inputFormat = options.inputFormat ?? '%Y-%m-%dT%H:%M:%S';
    this.outputFormat = options.outputFormat ?? defaultOutputFormat;
    this.maxDownstreamKeys = options.maxDownstreamKeys ?? null;
    validateTimezone(this.timezone);
    compileFormat(this.inputFormat);
    compileFormat(this.outputFormat);
    if (this.maxDownstreamKeys !== null && (!Number.isSafeInteger(this.maxDownstreamKeys) || this.maxDownstreamKeys < 1)) {
      throw new RangeError('maxDownstreamKeys must be a positive safe integer.');
    }
  }

  mapPartitionKey(partitionKey: string, partitionDate: Date | null = null): readonly PartitionMapping[] {
    validatePartitionKey(partitionKey);
    validateOptionalPartitionDate(partitionDate);
    const inputInstant = parseDateTimeKey(partitionKey, this.inputFormat, this.timezone);
    const normalizedParts = this.normalize(getDatePartsInTimezone(inputInstant, this.timezone));
    const normalizedInstant = dateFromZonedParts(normalizedParts, this.timezone);
    const mappedKey = formatDateTimeKey(normalizedParts, this.outputFormat, normalizedInstant, this.timezone);
    validatePartitionKey(mappedKey);
    return Object.freeze([
      Object.freeze({
        partitionKey: mappedKey,
        upstreamPartitionKeys: Object.freeze([partitionKey]),
        partitionDate: normalizedInstant,
      }),
    ]);
  }

  toDownstream(partitionKey: string): string {
    return this.mapPartitionKey(partitionKey)[0]!.partitionKey;
  }

  decodeDownstream(partitionKey: string): Date {
    validatePartitionKey(partitionKey);
    const decoded = parseDateTimeKey(partitionKey, this.outputFormat, this.timezone);
    return dateFromZonedParts(this.normalize(getDatePartsInTimezone(decoded, this.timezone)), this.timezone);
  }

  toPartitionDate(partitionKey: string): Date {
    return this.decodeDownstream(partitionKey);
  }

  encodeUpstream(value: unknown): string {
    if (!(value instanceof Date)) {
      throw new TypeError('Temporal partition mappers can only encode Date values.');
    }
    validateOptionalPartitionDate(value);
    const parts = getDatePartsInTimezone(value, this.timezone);
    return formatDateTimeKey(parts, this.inputFormat, value, this.timezone);
  }

  formatDownstream(value: string | Date): string {
    if (!(value instanceof Date) || Number.isNaN(value.getTime())) {
      throw new TypeError('Temporal partition mappers can only format valid Date values.');
    }
    const parts = getDatePartsInTimezone(value, this.timezone);
    return formatDateTimeKey(parts, this.outputFormat, value, this.timezone);
  }

  toDefinition(): PartitionMapperDefinition {
    return Object.freeze({
      type: this.type,
      timezone: this.timezone,
      inputFormat: this.inputFormat,
      outputFormat: this.outputFormat,
      ...(this.maxDownstreamKeys === null ? {} : { maxDownstreamKeys: this.maxDownstreamKeys }),
    });
  }

  protected abstract normalize(parts: DateParts): DateParts;
}

export class StartOfHourMapper extends TemporalPartitionMapperBase {
  constructor(options: TemporalPartitionMapperOptions = {}) {
    super('start_of_hour', '%Y-%m-%dT%H', options);
  }

  protected normalize(parts: DateParts): DateParts {
    return { ...parts, minute: 0, second: 0, millisecond: 0 };
  }
}

export class StartOfDayMapper extends TemporalPartitionMapperBase {
  constructor(options: TemporalPartitionMapperOptions = {}) {
    super('start_of_day', '%Y-%m-%d', options);
  }

  protected normalize(parts: DateParts): DateParts {
    return { ...parts, hour: 0, minute: 0, second: 0, millisecond: 0 };
  }
}

export class StartOfWeekMapper extends TemporalPartitionMapperBase {
  constructor(options: TemporalPartitionMapperOptions = {}) {
    super('start_of_week', '%Y-%m-%d (W%V)', options);
  }

  protected normalize(parts: DateParts): DateParts {
    const dayOfWeek = weekday(parts);
    return addCalendarDays(
      { ...parts, hour: 0, minute: 0, second: 0, millisecond: 0 },
      -((dayOfWeek + 6) % 7),
    );
  }
}

export class StartOfMonthMapper extends TemporalPartitionMapperBase {
  constructor(options: TemporalPartitionMapperOptions = {}) {
    super('start_of_month', '%Y-%m', options);
  }

  protected normalize(parts: DateParts): DateParts {
    return { ...parts, day: 1, hour: 0, minute: 0, second: 0, millisecond: 0 };
  }
}

export class StartOfQuarterMapper extends TemporalPartitionMapperBase {
  constructor(options: TemporalPartitionMapperOptions = {}) {
    super('start_of_quarter', '%Y-Q{quarter}', options);
  }

  protected normalize(parts: DateParts): DateParts {
    const firstMonth = Math.floor((parts.month - 1) / 3) * 3 + 1;
    return { ...parts, month: firstMonth, day: 1, hour: 0, minute: 0, second: 0, millisecond: 0 };
  }
}

export class StartOfYearMapper extends TemporalPartitionMapperBase {
  constructor(options: TemporalPartitionMapperOptions = {}) {
    super('start_of_year', '%Y', options);
  }

  protected normalize(parts: DateParts): DateParts {
    return { ...parts, month: 1, day: 1, hour: 0, minute: 0, second: 0, millisecond: 0 };
  }
}

export type TemporalPartitionMapper =
  | StartOfHourMapper
  | StartOfDayMapper
  | StartOfWeekMapper
  | StartOfMonthMapper
  | StartOfQuarterMapper
  | StartOfYearMapper;

export function deserializeTemporalPartitionMapper(
  definition: TemporalPartitionMapperDefinition,
): TemporalPartitionMapper {
  const options: TemporalPartitionMapperOptions = {
    timezone: definition.timezone,
    inputFormat: definition.inputFormat,
    outputFormat: definition.outputFormat,
    ...(definition.maxDownstreamKeys === undefined ? {} : { maxDownstreamKeys: definition.maxDownstreamKeys }),
  };
  switch (definition.type) {
    case 'start_of_hour':
      return new StartOfHourMapper(options);
    case 'start_of_day':
      return new StartOfDayMapper(options);
    case 'start_of_week':
      return new StartOfWeekMapper(options);
    case 'start_of_month':
      return new StartOfMonthMapper(options);
    case 'start_of_quarter':
      return new StartOfQuarterMapper(options);
    case 'start_of_year':
      return new StartOfYearMapper(options);
  }
}

function validateTimezone(timezone: string): void {
  if (typeof timezone !== 'string' || timezone.length === 0) {
    throw new TypeError('Temporal partition mapper timezone must not be empty.');
  }
  if (timezoneCache.has(timezone)) {
    return;
  }
  try {
    new Intl.DateTimeFormat('en-US', { timeZone: timezone }).resolvedOptions();
    timezoneCache.add(timezone);
  } catch (error) {
    const message = error instanceof Error ? error.message : String(error);
    throw new TypeError(`Invalid partition mapper timezone "${timezone}": ${message}`, { cause: error });
  }
}

function validateOptionalPartitionDate(value: Date | null): void {
  if (value !== null && (!(value instanceof Date) || Number.isNaN(value.getTime()))) {
    throw new TypeError('Partition mapper partitionDate must be a valid Date or null.');
  }
}

function compileFormat(format: string): CompiledFormat {
  const cached = formatCache.get(format);
  if (cached !== undefined) {
    return cached;
  }
  if (typeof format !== 'string' || format.length === 0 || format.length > 256) {
    throw new TypeError('Partition mapper formats must be non-empty strings of at most 256 characters.');
  }
  const expanded = expandCompositeFormat(format);
  let expression = '';
  const captures: FormatCapture[] = [];
  for (let index = 0; index < expanded.length;) {
    if (expanded.startsWith('{quarter}', index)) {
      expression += '(\\d{1,2})';
      captures.push({ directive: 'quarter' });
      index += '{quarter}'.length;
      continue;
    }
    if (expanded[index] !== '%') {
      expression += escapeRegExp(expanded[index]!);
      index += 1;
      continue;
    }
    const directive = expanded[index + 1];
    if (directive === undefined) {
      throw new TypeError('Partition mapper format directives must end with a conversion character.');
    }
    if (directive === '%') {
      expression += '%';
      index += 2;
      continue;
    }
    const pattern = capturePattern(directive);
    if (pattern === null) {
      throw new TypeError(`Unsupported partition mapper format directive "%${directive}".`);
    }
    expression += `(${pattern})`;
    captures.push({ directive });
    index += 2;
  }
  const compiled = Object.freeze({ expression: new RegExp(`^${expression}$`, 'i'), captures: Object.freeze(captures) });
  if (formatCache.size >= 512) {
    formatCache.clear();
  }
  formatCache.set(format, compiled);
  return compiled;
}

function expandCompositeFormat(format: string): string {
  let result = '';
  for (let index = 0; index < format.length; index += 1) {
    if (format[index] !== '%' || index + 1 >= format.length) {
      result += format[index];
      continue;
    }
    const next = format[index + 1]!;
    if (next === '%') {
      result += '%%';
      index += 1;
      continue;
    }
    const replacement = compositeFormats[next];
    if (replacement === undefined) {
      result += `%${next}`;
    } else {
      result += replacement;
    }
    index += 1;
  }
  return result;
}

function capturePattern(directive: string): string | null {
  switch (directive) {
    case 'Y': return '\\d{4}';
    case 'y': return '\\d{2}';
    case 'm':
    case 'd':
    case 'e':
    case 'H':
    case 'k':
    case 'I':
    case 'l':
    case 'M':
    case 'S': return '[ 0-9]?[0-9]';
    case 'f': return '\\d{1,6}';
    case 'j': return '\\d{1,3}';
    case 'U':
    case 'W':
    case 'V': return '\\d{1,2}';
    case 'G': return '\\d{4}';
    case 'u':
    case 'w': return '\\d';
    case 'a': return '(?:Sun|Mon|Tue|Wed|Thu|Fri|Sat)';
    case 'A': return '(?:Sunday|Monday|Tuesday|Wednesday|Thursday|Friday|Saturday)';
    case 'b': return '(?:Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)';
    case 'B': return '(?:January|February|March|April|May|June|July|August|September|October|November|December)';
    case 'p': return '(?:AM|PM)';
    case 'z': return '(?:Z|[+-]\\d{2}:?\\d{2}(?::?\\d{2})?)';
    case 'Z': return '[A-Za-z][A-Za-z0-9_+/:.-]*';
    case 's': return '-?\\d+';
    default: return null;
  }
}

function parseDateTimeKey(value: string, format: string, timezone: string): Date {
  const compiled = compileFormat(format);
  const match = compiled.expression.exec(value);
  if (match === null) {
    throw new TypeError(`Partition key "${value}" does not match format "${format}".`);
  }
  const fields = new Map<string, string>();
  for (const [index, capture] of compiled.captures.entries()) {
    fields.set(capture.directive, match[index + 1]!);
  }
  if (fields.has('s')) {
    const timestamp = Number(fields.get('s')) * 1000;
    if (!Number.isFinite(timestamp)) {
      throw new TypeError(`Partition key "${value}" contains an invalid Unix timestamp.`);
    }
    return new Date(timestamp);
  }

  let year = fields.has('Y')
    ? Number(fields.get('Y'))
    : fields.has('y')
      ? parseTwoDigitYear(Number(fields.get('y')))
      : fields.has('G')
        ? Number(fields.get('G'))
        : 1900;
  let month = fields.has('m')
    ? Number(fields.get('m'))
    : fields.has('b') || fields.has('B')
      ? monthNames.findIndex((name) => name.toLowerCase().startsWith(fields.get('b')?.toLowerCase() ?? fields.get('B')!.toLowerCase())) + 1
      : 1;
  let day = fields.has('d') || fields.has('e') ? Number(fields.get(fields.has('d') ? 'd' : 'e')) : 1;
  if (fields.has('quarter')) {
    const quarter = Number(fields.get('quarter'));
    if (quarter < 1 || quarter > 4) {
      throw new TypeError(`Partition key "${value}" contains an invalid quarter.`);
    }
    month = (quarter - 1) * 3 + 1;
    day = 1;
  }
  if (fields.has('j')) {
    const ordinal = Number(fields.get('j'));
    const ordinalDate = createUtcDate({ year, month: 1, day: ordinal, hour: 0, minute: 0, second: 0, millisecond: 0 });
    if (ordinal < 1 || ordinalDate.getUTCFullYear() !== year) {
      throw new TypeError(`Partition key "${value}" contains an invalid day of year.`);
    }
    month = ordinalDate.getUTCMonth() + 1;
    day = ordinalDate.getUTCDate();
  } else if (fields.has('V') && fields.has('G') && !fields.has('m') && !fields.has('d') && !fields.has('e')) {
    const isoDate = dateFromIsoWeek(Number(fields.get('G')), Number(fields.get('V')), Number(fields.get('u') ?? 1));
    year = isoDate.year;
    month = isoDate.month;
    day = isoDate.day;
  }
  let hour = Number(fields.get('H') ?? fields.get('k') ?? fields.get('I') ?? fields.get('l') ?? 0);
  if (fields.has('I') || fields.has('l')) {
    hour %= 12;
    if (fields.get('p')?.toUpperCase() === 'PM') {
      hour += 12;
    }
  }
  const fraction = fields.get('f') ?? '';
  const parts: DateParts = {
    year,
    month,
    day,
    hour,
    minute: Number(fields.get('M') ?? 0),
    second: Number(fields.get('S') ?? 0),
    millisecond: Number(fraction.padEnd(6, '0').slice(0, 3) || 0),
  };
  const wallClock = createUtcDate(parts);
  if (!sameDateParts(parts, getUtcDateParts(wallClock))) {
    throw new TypeError(`Partition key "${value}" contains an invalid date or time.`);
  }
  const offset = fields.get('z');
  if (offset !== undefined) {
    return new Date(wallClock.getTime() - parseUtcOffset(offset) * 60_000);
  }
  const zone = fields.get('Z')?.toUpperCase();
  return dateFromZonedParts(parts, zone === 'UTC' || zone === 'GMT' ? 'UTC' : timezone);
}

function parseTwoDigitYear(value: number): number {
  return value <= 68 ? 2000 + value : 1900 + value;
}

function parseUtcOffset(value: string): number {
  if (value === 'Z') {
    return 0;
  }
  const match = /^([+-])(\d{2}):?(\d{2})(?::?(\d{2}))?$/.exec(value);
  if (match === null) {
    throw new TypeError(`Invalid UTC offset "${value}" in partition key.`);
  }
  const hours = Number(match[2]);
  const minutes = Number(match[3]);
  const seconds = Number(match[4] ?? 0);
  if (hours > 23 || minutes > 59 || seconds > 59) {
    throw new TypeError(`Invalid UTC offset "${value}" in partition key.`);
  }
  const total = hours * 60 + minutes + seconds / 60;
  return match[1] === '-' ? -total : total;
}

function formatDateTimeKey(parts: DateParts, format: string, instant: Date, timezone: string): string {
  const localWeekday = weekday(parts);
  const iso = getIsoWeek(parts);
  const ordinal = Math.floor((createUtcDate(parts).getTime() - createUtcDate({ ...parts, month: 1, day: 1 }).getTime()) / 86_400_000) + 1;
  const quarter = Math.floor((parts.month - 1) / 3) + 1;
  const offsetMinutes = getUtcOffsetMinutes(instant, timezone);
  const values: Readonly<Record<string, string>> = {
    Y: String(parts.year).padStart(4, '0'),
    y: String(parts.year % 100).padStart(2, '0'),
    m: String(parts.month).padStart(2, '0'),
    d: String(parts.day).padStart(2, '0'),
    e: String(parts.day).padStart(2, ' '),
    H: String(parts.hour).padStart(2, '0'),
    k: String(parts.hour).padStart(2, ' '),
    I: String((parts.hour % 12) || 12).padStart(2, '0'),
    l: String((parts.hour % 12) || 12).padStart(2, ' '),
    M: String(parts.minute).padStart(2, '0'),
    S: String(parts.second).padStart(2, '0'),
    f: `${String(parts.millisecond).padStart(3, '0')}000`,
    j: String(ordinal).padStart(3, '0'),
    U: String(sundayWeekNumber(parts)).padStart(2, '0'),
    W: String(mondayWeekNumber(parts)).padStart(2, '0'),
    V: String(iso.week).padStart(2, '0'),
    G: String(iso.year).padStart(4, '0'),
    u: String(localWeekday === 0 ? 7 : localWeekday),
    w: String(localWeekday),
    a: weekdayNames[localWeekday]!.slice(0, 3),
    A: weekdayNames[localWeekday]!,
    b: monthNames[parts.month - 1]!.slice(0, 3),
    B: monthNames[parts.month - 1]!,
    p: parts.hour < 12 ? 'AM' : 'PM',
    z: formatUtcOffset(offsetMinutes),
    Z: getTimezoneName(instant, timezone),
    s: String(Math.floor(instant.getTime() / 1000)),
    '%': '%',
  };
  return expandCompositeFormat(format).replace(/%([A-Za-z%])|\{quarter\}/g, (match, directive: string | undefined) => {
    if (match === '{quarter}') {
      return String(quarter);
    }
    return values[directive ?? ''] ?? match;
  });
}

/** @internal */
export function dateFromZonedParts(parts: DateParts, timezone: string): Date {
  validateTimezone(timezone);
  const target = createUtcDate(parts).getTime();
  let candidate = target;
  const seen = new Set<number>();
  const options: { readonly candidate: number; readonly wallDelta: number }[] = [];
  for (let attempt = 0; attempt < 8 && !seen.has(candidate); attempt += 1) {
    seen.add(candidate);
    const local = getDatePartsInTimezone(new Date(candidate), timezone);
    const wallDelta = createUtcDate(parts).getTime() - createUtcDate(local).getTime();
    options.push({ candidate, wallDelta: -wallDelta });
    if (wallDelta === 0) {
      return new Date(candidate);
    }
    candidate += wallDelta;
  }
  const after = options
    .filter((option) => option.wallDelta >= 0)
    .sort((left, right) => left.wallDelta - right.wallDelta || left.candidate - right.candidate)[0];
  const chosen = after ?? options.sort((left, right) => right.wallDelta - left.wallDelta)[0];
  if (chosen === undefined) {
    throw new TypeError(`Could not interpret local partition date in timezone "${timezone}".`);
  }
  return new Date(chosen.candidate);
}

function getDatePartsInTimezone(value: Date, timezone: string): DateParts {
  let formatter = timezonePartsFormatters.get(timezone);
  if (formatter === undefined) {
    formatter = new Intl.DateTimeFormat('en-US', {
      timeZone: timezone,
      year: 'numeric',
      month: '2-digit',
      day: '2-digit',
      hour: '2-digit',
      minute: '2-digit',
      second: '2-digit',
      hourCycle: 'h23',
    });
    timezonePartsFormatters.set(timezone, formatter);
  }
  const parts = formatter.formatToParts(value);
  const values = new Map(parts.map((part) => [part.type, part.value]));
  return {
    year: Number(values.get('year')),
    month: Number(values.get('month')),
    day: Number(values.get('day')),
    hour: Number(values.get('hour')),
    minute: Number(values.get('minute')),
    second: Number(values.get('second')),
    millisecond: value.getUTCMilliseconds(),
  };
}

function getUtcDateParts(value: Date): DateParts {
  return {
    year: value.getUTCFullYear(),
    month: value.getUTCMonth() + 1,
    day: value.getUTCDate(),
    hour: value.getUTCHours(),
    minute: value.getUTCMinutes(),
    second: value.getUTCSeconds(),
    millisecond: value.getUTCMilliseconds(),
  };
}

function createUtcDate(parts: DateParts): Date {
  const date = new Date(0);
  date.setUTCHours(parts.hour, parts.minute, parts.second, parts.millisecond);
  date.setUTCFullYear(parts.year, parts.month - 1, parts.day);
  return date;
}

function sameDateParts(left: DateParts, right: DateParts): boolean {
  return left.year === right.year &&
    left.month === right.month &&
    left.day === right.day &&
    left.hour === right.hour &&
    left.minute === right.minute &&
    left.second === right.second &&
    left.millisecond === right.millisecond;
}

function weekday(parts: DateParts): number {
  return createUtcDate(parts).getUTCDay();
}

function addCalendarDays(parts: DateParts, amount: number): DateParts {
  const date = createUtcDate(parts);
  date.setUTCDate(date.getUTCDate() + amount);
  return getUtcDateParts(date);
}

function getIsoWeek(parts: DateParts): { readonly year: number; readonly week: number } {
  const date = createUtcDate({ ...parts, hour: 0, minute: 0, second: 0, millisecond: 0 });
  date.setUTCDate(date.getUTCDate() + 4 - (date.getUTCDay() || 7));
  const year = date.getUTCFullYear();
  const firstThursday = createUtcDate({ year, month: 1, day: 4, hour: 0, minute: 0, second: 0, millisecond: 0 });
  firstThursday.setUTCDate(firstThursday.getUTCDate() + 4 - (firstThursday.getUTCDay() || 7));
  return { year, week: Math.floor((date.getTime() - firstThursday.getTime()) / 604_800_000) + 1 };
}

function dateFromIsoWeek(year: number, week: number, isoWeekday: number): DateParts {
  if (week < 1 || week > 53 || isoWeekday < 1 || isoWeekday > 7) {
    throw new TypeError('ISO week partition keys must use a week from 1 through 53 and weekday from 1 through 7.');
  }
  const januaryFourth = createUtcDate({ year, month: 1, day: 4, hour: 0, minute: 0, second: 0, millisecond: 0 });
  const monday = addCalendarDays(getUtcDateParts(januaryFourth), -((januaryFourth.getUTCDay() + 6) % 7));
  const date = addCalendarDays(monday, (week - 1) * 7 + isoWeekday - 1);
  const actualWeek = getIsoWeek(date);
  if (actualWeek.year !== year || actualWeek.week !== week) {
    throw new TypeError(`ISO week ${week} does not exist in year ${year}.`);
  }
  return date;
}

function sundayWeekNumber(parts: DateParts): number {
  const dayOfYear = Math.floor((createUtcDate(parts).getTime() - createUtcDate({ ...parts, month: 1, day: 1 }).getTime()) / 86_400_000);
  return Math.floor((dayOfYear + weekday({ ...parts, month: 1, day: 1 })) / 7);
}

function mondayWeekNumber(parts: DateParts): number {
  const dayOfYear = Math.floor((createUtcDate(parts).getTime() - createUtcDate({ ...parts, month: 1, day: 1 }).getTime()) / 86_400_000);
  const januaryFirstDay = weekday({ ...parts, month: 1, day: 1 });
  return Math.floor((dayOfYear + (januaryFirstDay + 6) % 7) / 7);
}

function getUtcOffsetMinutes(value: Date, timezone: string): number {
  const instant = new Date(Math.floor(value.getTime() / 1000) * 1000);
  const local = getDatePartsInTimezone(instant, timezone);
  return Math.round((createUtcDate(local).getTime() - instant.getTime()) / 60_000);
}

function formatUtcOffset(offsetMinutes: number): string {
  const sign = offsetMinutes < 0 ? '-' : '+';
  const absolute = Math.abs(offsetMinutes);
  const hours = Math.floor(absolute / 60);
  const minutes = Math.floor(absolute % 60);
  return `${sign}${String(hours).padStart(2, '0')}${String(minutes).padStart(2, '0')}`;
}

function getTimezoneName(value: Date, timezone: string): string {
  let formatter = timezoneNameFormatters.get(timezone);
  if (formatter === undefined) {
    formatter = new Intl.DateTimeFormat('en-US', { timeZone: timezone, timeZoneName: 'short' });
    timezoneNameFormatters.set(timezone, formatter);
  }
  return formatter
    .formatToParts(value)
    .find((part) => part.type === 'timeZoneName')?.value ?? timezone;
}

function escapeRegExp(value: string): string {
  return value.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
}
