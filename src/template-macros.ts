import { randomUUID } from 'node:crypto';

interface DateParts {
  readonly year: number;
  readonly month: number;
  readonly day: number;
  readonly hour: number;
  readonly minute: number;
  readonly second: number;
  readonly microsecond: number;
}

interface MacroTimezone {
  readonly name: string;
  readonly offsetMinutes: number | null;
}

const months = Object.freeze([
  'January', 'February', 'March', 'April', 'May', 'June',
  'July', 'August', 'September', 'October', 'November', 'December',
]);
const weekdays = Object.freeze([
  'Sunday', 'Monday', 'Tuesday', 'Wednesday', 'Thursday', 'Friday', 'Saturday',
]);
const formatterCache = new Map<string, Intl.DateTimeFormat>();

class PythonDateTime {
  readonly #timestamp: number;
  readonly #microsecondRemainder: number;
  readonly #timezone: MacroTimezone | null;

  constructor(
    year: number,
    month: number,
    day: number,
    hour = 0,
    minute = 0,
    second = 0,
    microsecond = 0,
    timezone: MacroTimezone | null = null,
  ) {
    validateDateParts({ year, month, day, hour, minute, second, microsecond });
    const wall = new Date(0);
    wall.setUTCFullYear(year, month - 1, day);
    wall.setUTCHours(hour, minute, second, Math.floor(microsecond / 1_000));
    this.#timestamp = wall.getTime() - (timezone === null ? 0 : offsetMinutesAt(timezone, wall) * 60_000);
    this.#microsecondRemainder = microsecond % 1_000;
    this.#timezone = timezone;
    Object.freeze(this);
  }

  static fromDate(value: Date, timezone: MacroTimezone | null): PythonDateTime {
    const parts = timezone === null ? localParts(value) : timezone.offsetMinutes === null
      ? zonedParts(value, timezone.name)
      : utcParts(new Date(value.getTime() + timezone.offsetMinutes * 60_000));
    return new PythonDateTime(
      parts.year, parts.month, parts.day, parts.hour, parts.minute, parts.second, parts.microsecond, timezone,
    );
  }

  static fromUtcDate(value: Date): PythonDateTime {
    const parts = utcParts(value);
    return new PythonDateTime(
      parts.year, parts.month, parts.day, parts.hour, parts.minute, parts.second, parts.microsecond,
    );
  }

  #parts(): DateParts {
    const date = new Date(this.#timestamp);
    const fields = this.#timezone === null ? utcParts(date) : this.#timezone.offsetMinutes === null
      ? zonedParts(date, this.#timezone.name)
      : utcParts(new Date(this.#timestamp + this.#timezone.offsetMinutes * 60_000));
    return { ...fields, microsecond: date.getUTCMilliseconds() * 1_000 + this.#microsecondRemainder };
  }

  get year(): number { return this.#parts().year; }
  get month(): number { return this.#parts().month; }
  get day(): number { return this.#parts().day; }
  get hour(): number { return this.#parts().hour; }
  get minute(): number { return this.#parts().minute; }
  get second(): number { return this.#parts().second; }
  get microsecond(): number { return this.#parts().microsecond; }
  get tzinfo(): MacroTimezone | null { return this.#timezone; }

  weekday(): number {
    const value = this.#parts();
    return new Date(Date.UTC(value.year, value.month - 1, value.day)).getUTCDay();
  }

  isoweekday(): number {
    const value = this.weekday();
    return value === 0 ? 7 : value;
  }

  strftime(format: string): string {
    const offset = this.#timezone === null ? null : offsetMinutesAt(this.#timezone, new Date(this.#timestamp));
    return formatPythonDate(this.#parts(), format, offset, this.#timezone?.name ?? null, this.#timestamp / 1_000);
  }

  isoformat(sep = 'T', timespec = 'auto'): string {
    const value = this.#parts();
    const date = padYear(value.year) + '-' + twoDigits(value.month) + '-' + twoDigits(value.day);
    const time = formatTime(value.hour, value.minute, value.second, value.microsecond, timespec);
    const offset = this.#timezone === null ? '' : formatOffset(offsetMinutesAt(this.#timezone, new Date(this.#timestamp)));
    return date + sep + time + offset;
  }

  timestamp(): number {
    if (this.#timezone !== null) {
      return this.#timestamp / 1_000 + this.#microsecondRemainder / 1_000_000;
    }
    const value = this.#parts();
    return new Date(
      value.year, value.month - 1, value.day, value.hour, value.minute, value.second,
      Math.floor(value.microsecond / 1_000),
    ).getTime() / 1_000 + (value.microsecond % 1_000) / 1_000_000;
  }

  toDate(): Date {
    return new Date(this.#timestamp);
  }

  toJSON(): string {
    return this.isoformat();
  }

  toString(): string {
    return this.isoformat(' ');
  }

  valueOf(): number {
    return this.#timestamp + this.#microsecondRemainder / 1_000;
  }
}

class PythonTimedelta {
  readonly #microseconds: number;

  constructor(microseconds: number) {
    if (!Number.isFinite(microseconds)) {
      throw new RangeError('Timedelta values must be finite.');
    }
    this.#microseconds = Math.round(microseconds);
    Object.freeze(this);
  }

  get days(): number {
    return Math.floor(this.#microseconds / 86_400_000_000);
  }

  get seconds(): number {
    return Math.floor(this.#microseconds / 1_000_000) - this.days * 86_400;
  }

  get microseconds(): number {
    return this.#microseconds - (this.days * 86_400 + this.seconds) * 1_000_000;
  }

  total_seconds(): number {
    return this.#microseconds / 1_000_000;
  }

  valueOf(): number {
    return this.#microseconds / 1_000;
  }

  toString(): string {
    const sign = this.#microseconds < 0 ? '-' : '';
    const absolute = Math.abs(this.#microseconds);
    const days = Math.floor(absolute / 86_400_000_000);
    const remainder = absolute - days * 86_400_000_000;
    const hours = Math.floor(remainder / 3_600_000_000);
    const minutes = Math.floor(remainder / 60_000_000) % 60;
    const seconds = (remainder / 1_000_000) % 60;
    const dayPart = days === 0 ? '' : String(days) + ' day' + (days === 1 ? '' : 's') + ', ';
    const secondPart = Number.isInteger(seconds)
      ? String(seconds).padStart(2, '0')
      : seconds.toFixed(6).padStart(9, '0');
    return sign + dayPart + twoDigits(hours) + ':' + twoDigits(minutes) + ':' + secondPart;
  }
}

type DateTimeMacro = ((...arguments_: unknown[]) => PythonDateTime) & {
  now(timezone?: unknown): PythonDateTime;
  today(): PythonDateTime;
  utcnow(): PythonDateTime;
  fromtimestamp(timestamp: unknown, timezone?: unknown): PythonDateTime;
  fromisoformat(value: unknown): PythonDateTime;
  strptime(value: unknown, format: unknown): PythonDateTime;
};

type TimedeltaMacro = ((...arguments_: unknown[]) => PythonTimedelta) & {
  min: PythonTimedelta;
  max: PythonTimedelta;
  resolution: PythonTimedelta;
};

export function createAirflowMacros(defaultTimezone: string): Readonly<Record<string, unknown>> {
  const utc: MacroTimezone = Object.freeze({ name: 'UTC', offsetMinutes: 0 });
  const defaultZone = makeTimezone(defaultTimezone);
  const datetime = Object.assign(
    (...arguments_: unknown[]) => makeDateTime(arguments_),
    {
      now(timezone?: unknown): PythonDateTime {
        return PythonDateTime.fromDate(
          new Date(),
          timezone === undefined || timezone === null ? null : asTimezone(timezone, defaultZone),
        );
      },
      today(): PythonDateTime {
        return PythonDateTime.fromDate(new Date(), null);
      },
      utcnow(): PythonDateTime {
        return PythonDateTime.fromUtcDate(new Date());
      },
      fromtimestamp(timestamp: unknown, timezone?: unknown): PythonDateTime {
        return PythonDateTime.fromDate(
          new Date(asNumber(timestamp, 'timestamp') * 1_000),
          timezone === undefined || timezone === null ? null : asTimezone(timezone, defaultZone),
        );
      },
      fromisoformat(value: unknown): PythonDateTime {
        return parseIsoDateTime(asString(value, 'value'));
      },
      strptime(value: unknown, format: unknown): PythonDateTime {
        return parsePythonDateTime(asString(value, 'value'), asString(format, 'format'));
      },
    },
  ) as DateTimeMacro;
  const timedelta = Object.assign(
    (...arguments_: unknown[]) => makeTimedelta(arguments_),
    {
      min: new PythonTimedelta(-999_999_999 * 86_400_000_000),
      max: new PythonTimedelta(999_999_999 * 86_400_000_000 + 86_399_999_999),
      resolution: new PythonTimedelta(1),
    },
  ) as TimedeltaMacro;

  let randomState: number | null = null;
  const randomValue = (): number => {
    if (randomState === null) {
      return Math.random();
    }
    randomState = (Math.imul(randomState, 1_664_525) + 1_013_904_223) >>> 0;
    return randomState / 0x1_0000_0000;
  };
  const random = Object.assign(randomValue, {
    random: randomValue,
    randint(minimum: unknown, maximum: unknown): number {
      const min = Math.ceil(asNumber(minimum, 'minimum'));
      const max = Math.floor(asNumber(maximum, 'maximum'));
      if (max < min) {
        throw new RangeError('randint maximum must be at least minimum.');
      }
      return min + Math.floor(randomValue() * (max - min + 1));
    },
    uniform(minimum: unknown, maximum: unknown): number {
      const min = asNumber(minimum, 'minimum');
      return min + randomValue() * (asNumber(maximum, 'maximum') - min);
    },
    choice<T>(values: readonly T[] | string): T | string {
      const items = typeof values === 'string' ? [...values] : values;
      if (items.length === 0) {
        throw new RangeError('Cannot choose from an empty sequence.');
      }
      return items[Math.floor(randomValue() * items.length)] as T | string;
    },
    randrange(start: unknown, stop?: unknown, step: unknown = 1): number {
      const first = asInteger(start, 'start');
      const end = stop === undefined ? first : asInteger(stop, 'stop');
      const actualStart = stop === undefined ? 0 : first;
      const increment = asInteger(step, 'step');
      if (increment === 0) {
        throw new RangeError('randrange step must not be zero.');
      }
      const length = increment > 0
        ? Math.ceil((end - actualStart) / increment)
        : Math.ceil((actualStart - end) / -increment);
      if (length < 1) {
        throw new RangeError('randrange has an empty range.');
      }
      return actualStart + Math.floor(randomValue() * length) * increment;
    },
    seed(value?: unknown): void {
      const text = value === undefined ? String(Date.now()) : String(value);
      let seed = 2_166_136_261;
      for (const character of text) {
        seed = Math.imul(seed ^ character.charCodeAt(0), 16_777_619);
      }
      randomState = seed >>> 0;
    },
  });

  const dateutil = Object.freeze({
    parser: Object.freeze({
      parse(value: unknown): PythonDateTime {
        return parseFlexibleDateTime(asString(value, 'value'));
      },
      isoparse(value: unknown): PythonDateTime {
        return parseIsoDateTime(asString(value, 'value'));
      },
    }),
    tz: Object.freeze({
      UTC: utc,
      gettz(name: unknown): MacroTimezone {
        return makeTimezone(asString(name, 'timezone'));
      },
    }),
  });
  const time = Object.freeze({
    time: () => Date.now() / 1_000,
    gmtime: (timestamp?: unknown) => makeTimeStruct(
      PythonDateTime.fromDate(
        new Date((timestamp === undefined ? Date.now() / 1_000 : asNumber(timestamp, 'timestamp')) * 1_000),
        utc,
      ),
    ),
    localtime: (timestamp?: unknown) => makeTimeStruct(
      PythonDateTime.fromDate(
        new Date((timestamp === undefined ? Date.now() / 1_000 : asNumber(timestamp, 'timestamp')) * 1_000),
        null,
      ),
    ),
    strftime(format: unknown, value?: unknown): string {
      const date = value === undefined
        ? PythonDateTime.fromDate(new Date(), null)
        : parseFlexibleDateTime(asString(value, 'value'));
      return date.strftime(asString(format, 'format'));
    },
    ctime(timestamp?: unknown): string {
      const date = PythonDateTime.fromDate(
        new Date((timestamp === undefined ? Date.now() / 1_000 : asNumber(timestamp, 'timestamp')) * 1_000),
        null,
      );
      return date.strftime('%a %b %e %H:%M:%S %Y');
    },
  });

  return Object.freeze({
    datetime: Object.freeze(datetime),
    timedelta: Object.freeze(timedelta),
    dateutil,
    time,
    uuid: Object.freeze({ uuid4: () => randomUUID() }),
    random: Object.freeze(random),
    json: Object.freeze({
      loads: (value: unknown) => JSON.parse(asString(value, 'value')) as unknown,
      dumps: (value: unknown) => JSON.stringify(value),
    }),
    ds_add(value: unknown, days: unknown): string {
      const date = parsePythonDateTime(asString(value, 'value'), '%Y-%m-%d');
      const adjusted = new Date(Date.UTC(date.year, date.month - 1, date.day + asNumber(days, 'days')));
      return padYear(adjusted.getUTCFullYear()) + '-' +
        twoDigits(adjusted.getUTCMonth() + 1) + '-' + twoDigits(adjusted.getUTCDate());
    },
    ds_format(value: unknown, inputFormat: unknown, outputFormat: unknown): string {
      return parsePythonDateTime(asString(value, 'value'), asString(inputFormat, 'inputFormat'))
        .strftime(asString(outputFormat, 'outputFormat'));
    },
    ds_format_locale(value: unknown, inputFormat: unknown, outputFormat: unknown, locale?: unknown): string {
      const date = parsePythonDateTime(asString(value, 'value'), asString(inputFormat, 'inputFormat'));
      return formatLocaleDateTime(
        date,
        asString(outputFormat, 'outputFormat'),
        locale === undefined ? 'en-US' : asString(locale, 'locale'),
      );
    },
    datetime_diff_for_humans(value: unknown, since?: unknown): string {
      const date = asEpochMilliseconds(value, 'value');
      const reference = since === undefined ? Date.now() : asEpochMilliseconds(since, 'since');
      return relativeDateTime(date, reference);
    },
  });
}

function makeDateTime(arguments_: readonly unknown[]): PythonDateTime {
  const values = splitArguments(arguments_);
  return new PythonDateTime(
    integerArgument(values.named.year, values.positional[0], 'year'),
    integerArgument(values.named.month, values.positional[1], 'month'),
    integerArgument(values.named.day, values.positional[2], 'day'),
    integerArgument(values.named.hour, values.positional[3], 'hour', 0),
    integerArgument(values.named.minute, values.positional[4], 'minute', 0),
    integerArgument(values.named.second, values.positional[5], 'second', 0),
    integerArgument(values.named.microsecond, values.positional[6], 'microsecond', 0),
    asTimezone(values.named.tzinfo ?? values.positional[7], null),
  );
}

function makeTimedelta(arguments_: readonly unknown[]): PythonTimedelta {
  const values = splitArguments(arguments_);
  if (values.positional.length > 3) {
    throw new TypeError('timedelta accepts at most three positional arguments.');
  }
  const days = asNumber(values.named.days ?? values.positional[0] ?? 0, 'days');
  const seconds = asNumber(values.named.seconds ?? values.positional[1] ?? 0, 'seconds');
  const microseconds = asNumber(values.named.microseconds ?? values.positional[2] ?? 0, 'microseconds');
  const milliseconds = asNumber(values.named.milliseconds ?? 0, 'milliseconds');
  const minutes = asNumber(values.named.minutes ?? 0, 'minutes');
  const hours = asNumber(values.named.hours ?? 0, 'hours');
  const weeks = asNumber(values.named.weeks ?? 0, 'weeks');
  const total = (days * 86_400 + seconds + milliseconds / 1_000 + minutes * 60 + hours * 3_600 + weeks * 604_800) *
    1_000_000 + microseconds;
  return new PythonTimedelta(total);
}

function splitArguments(arguments_: readonly unknown[]): {
  readonly positional: readonly unknown[];
  readonly named: Readonly<Record<string, unknown>>;
} {
  const last = arguments_.at(-1);
  if (isRecord(last) && !(last instanceof Date)) {
    return { positional: arguments_.slice(0, -1), named: last };
  }
  return { positional: arguments_, named: Object.freeze({}) };
}

function parsePythonDateTime(value: string, format: string): PythonDateTime {
  const normalized = format.replaceAll('%F', '%Y-%m-%d').replaceAll('%T', '%H:%M:%S')
    .replaceAll('%R', '%H:%M').replaceAll('%D', '%m/%d/%y');
  const captures: string[] = [];
  let expression = '^';
  for (let index = 0; index < normalized.length; index += 1) {
    const character = normalized[index] as string;
    if (character === '%') {
      const directive = normalized[index + 1];
      if (directive === undefined) {
        throw new TypeError('Date format ends with an incomplete directive.');
      }
      index += 1;
      if (directive === '%') {
        expression += '%';
      } else {
        captures.push(directive);
        expression += '(' + parsePattern(directive) + ')';
      }
    } else if (/\s/u.test(character)) {
      while (index + 1 < normalized.length && /\s/u.test(normalized[index + 1] as string)) {
        index += 1;
      }
      expression += '\\s+';
    } else {
      expression += escapeRegExp(character);
    }
  }
  const match = new RegExp(expression + '$', 'iu').exec(value);
  if (match === null) {
    throw new TypeError('Date "' + value + '" does not match format "' + format + '".');
  }
  const fields = { year: 1900, month: 1, day: 1, hour: 0, minute: 0, second: 0, microsecond: 0 };
  let hour12: number | null = null;
  let period: string | null = null;
  let ordinalDay: number | null = null;
  let timezone: MacroTimezone | null = null;
  captures.forEach((directive, index) => {
    const captured = match[index + 1] ?? '';
    const number = Number(captured.trim());
    switch (directive) {
      case 'Y': fields.year = number; break;
      case 'y': fields.year = number <= 68 ? 2_000 + number : 1_900 + number; break;
      case 'm': fields.month = number; break;
      case 'd': case 'e': fields.day = number; break;
      case 'H': fields.hour = number; break;
      case 'I': hour12 = number; break;
      case 'M': fields.minute = number; break;
      case 'S': fields.second = number; break;
      case 'f': fields.microsecond = Number(captured.padEnd(6, '0')); break;
      case 'j': ordinalDay = number; break;
      case 'b': case 'B': fields.month = monthIndex(captured) + 1; break;
      case 'p': period = captured.toUpperCase(); break;
      case 'z': timezone = offsetTimezone(captured); break;
      case 'Z':
        if (captured.toUpperCase() === 'UTC' || captured.toUpperCase() === 'GMT') {
          timezone = Object.freeze({ name: 'UTC', offsetMinutes: 0 });
        }
        break;
      default: break;
    }
  });
  if (hour12 !== null) {
    if (hour12 < 1 || hour12 > 12) {
      throw new RangeError('Twelve-hour clock values must be from 1 through 12.');
    }
    fields.hour = (hour12 % 12) + (period === 'PM' ? 12 : 0);
  }
  if (ordinalDay !== null) {
    if (ordinalDay < 1 || ordinalDay > (isLeapYear(fields.year) ? 366 : 365)) {
      throw new RangeError('Day of year is outside its supported range.');
    }
    const date = new Date(Date.UTC(fields.year, 0, ordinalDay));
    fields.month = date.getUTCMonth() + 1;
    fields.day = date.getUTCDate();
  }
  return new PythonDateTime(
    fields.year, fields.month, fields.day, fields.hour, fields.minute, fields.second, fields.microsecond, timezone,
  );
}

function parsePattern(directive: string): string {
  switch (directive) {
    case 'Y': return '[+-]?\\d{1,6}';
    case 'y': return '\\d{2}';
    case 'm': case 'd': case 'e': case 'H': case 'I': case 'M': case 'S': return '\\s?\\d{1,2}';
    case 'f': return '\\d{1,6}';
    case 'j': return '\\d{1,3}';
    case 'b': return months.map((month) => month.slice(0, 3)).sort(longestFirst).map(escapeRegExp).join('|');
    case 'B': return months.slice().sort(longestFirst).map(escapeRegExp).join('|');
    case 'a': return weekdays.map((day) => day.slice(0, 3)).sort(longestFirst).map(escapeRegExp).join('|');
    case 'A': return weekdays.slice().sort(longestFirst).map(escapeRegExp).join('|');
    case 'p': return 'AM|PM';
    case 'z': return 'Z|[+-]\\d{2}:?\\d{2}';
    case 'Z': return '[A-Za-z_+/-]+';
    default: throw new TypeError('Unsupported date format directive "%' + directive + '".');
  }
}

function parseIsoDateTime(value: string): PythonDateTime {
  const match = /^([+-]?\d{4,6})-(\d{2})-(\d{2})(?:[Tt ](\d{2}):(\d{2})(?::(\d{2})(?:[.,](\d{1,6}))?)?(Z|[+-]\d{2}:?\d{2})?)?$/u.exec(value);
  if (match === null) {
    throw new TypeError('Date "' + value + '" is not a supported ISO date-time.');
  }
  const timezone = match[8] === undefined ? null : offsetTimezone(match[8]);
  return new PythonDateTime(
    Number(match[1]), Number(match[2]), Number(match[3]), Number(match[4] ?? 0), Number(match[5] ?? 0),
    Number(match[6] ?? 0), Number((match[7] ?? '').padEnd(6, '0') || 0), timezone,
  );
}

function parseFlexibleDateTime(value: string): PythonDateTime {
  try {
    return parseIsoDateTime(value);
  } catch {
    const timestamp = Date.parse(value);
    if (!Number.isFinite(timestamp)) {
      throw new TypeError('Date "' + value + '" could not be parsed.');
    }
    return PythonDateTime.fromDate(new Date(timestamp), null);
  }
}

function formatPythonDate(
  parts: DateParts,
  format: string,
  offset: number | null,
  timezone: string | null,
  timestamp: number | null,
): string {
  const date = new Date(Date.UTC(parts.year, parts.month - 1, parts.day));
  const weekday = date.getUTCDay();
  const dayOfYear = Math.floor((date.getTime() - Date.UTC(parts.year, 0, 1)) / 86_400_000) + 1;
  const values: Readonly<Record<string, string>> = {
    Y: padYear(parts.year),
    y: twoDigits(((parts.year % 100) + 100) % 100),
    m: twoDigits(parts.month),
    d: twoDigits(parts.day),
    e: String(parts.day).padStart(2, ' '),
    H: twoDigits(parts.hour),
    I: twoDigits((parts.hour % 12) || 12),
    M: twoDigits(parts.minute),
    S: twoDigits(parts.second),
    f: String(parts.microsecond).padStart(6, '0'),
    a: (weekdays[weekday] ?? '').slice(0, 3),
    A: weekdays[weekday] ?? '',
    b: (months[parts.month - 1] ?? '').slice(0, 3),
    B: months[parts.month - 1] ?? '',
    p: parts.hour < 12 ? 'AM' : 'PM',
    w: String(weekday),
    u: String(weekday === 0 ? 7 : weekday),
    j: String(dayOfYear).padStart(3, '0'),
    z: offset === null ? '' : formatOffsetCompact(offset),
    Z: timezone ?? '',
    s: String(Math.floor((timestamp ?? date.getTime()) / 1_000)),
  };
  return format.replace(/%([a-zA-Z%])/gu, (_match, directive: string) =>
    directive === '%' ? '%' : values[directive] ?? '%' + directive);
}

function formatLocaleDateTime(date: PythonDateTime, pattern: string, locale: string): string {
  const normalizedLocale = locale.replace('_', '-');
  const value = new Date(Date.UTC(date.year, date.month - 1, date.day, date.hour, date.minute, date.second));
  const tokenPattern = /yyyy|yyy|yy|y|MMMMM|MMMM|MMM|MM|M|dd|d|EEEE|EEE|EE|E|HH|H|hh|h|mm|m|ss|s|a/gu;
  return pattern.replace(tokenPattern, (token) => {
    const first = token[0];
    const length = token.length;
    if (first === 'y') {
      const year = length === 2 ? ((date.year % 100) + 100) % 100 : date.year;
      return length === 2 ? twoDigits(year) : String(year).padStart(length > 2 ? length : 1, '0');
    }
    if (first === 'M') {
      if (length <= 2) {
        return length === 2 ? twoDigits(date.month) : String(date.month);
      }
      return new Intl.DateTimeFormat(normalizedLocale, {
        month: length === 3 ? 'short' : length === 5 ? 'narrow' : 'long',
        timeZone: 'UTC',
      }).format(value);
    }
    if (first === 'd') {
      return length === 2 ? twoDigits(date.day) : String(date.day);
    }
    if (first === 'E') {
      return new Intl.DateTimeFormat(normalizedLocale, {
        weekday: length <= 3 ? 'short' : 'long',
        timeZone: 'UTC',
      }).format(value);
    }
    if (first === 'H') {
      return length === 2 ? twoDigits(date.hour) : String(date.hour);
    }
    if (first === 'h') {
      const hour = (date.hour % 12) || 12;
      return length === 2 ? twoDigits(hour) : String(hour);
    }
    if (first === 'm') {
      return length === 2 ? twoDigits(date.minute) : String(date.minute);
    }
    if (first === 's') {
      return length === 2 ? twoDigits(date.second) : String(date.second);
    }
    return date.hour < 12 ? 'AM' : 'PM';
  });
}

function relativeDateTime(value: number, since: number): string {
  const seconds = (value - since) / 1_000;
  const distance = Math.abs(seconds);
  const unit: Intl.RelativeTimeFormatUnit = distance < 45
    ? 'second'
    : distance < 2_700
      ? 'minute'
      : distance < 79_200
        ? 'hour'
        : distance < 2_246_400
          ? 'day'
          : distance < 27_648_000
            ? 'month'
            : 'year';
  const divisor = unit === 'second' ? 1 : unit === 'minute' ? 60 : unit === 'hour' ? 3_600
    : unit === 'day' ? 86_400 : unit === 'month' ? 2_592_000 : 31_536_000;
  return new Intl.RelativeTimeFormat('en', { numeric: 'auto' }).format(Math.round(seconds / divisor), unit);
}

function makeTimeStruct(value: PythonDateTime): Readonly<Record<string, number>> {
  const day = value.weekday();
  const yearDay = Math.floor((Date.UTC(value.year, value.month - 1, value.day) - Date.UTC(value.year, 0, 1)) / 86_400_000) + 1;
  return Object.freeze({
    tm_year: value.year,
    tm_mon: value.month,
    tm_mday: value.day,
    tm_hour: value.hour,
    tm_min: value.minute,
    tm_sec: value.second,
    tm_wday: (day + 6) % 7,
    tm_yday: yearDay,
    tm_isdst: 0,
  });
}

function asEpochMilliseconds(value: unknown, name: string): number {
  if (value instanceof PythonDateTime) {
    return value.toDate().getTime();
  }
  if (value instanceof Date) {
    return value.getTime();
  }
  if (typeof value === 'number' && Number.isFinite(value)) {
    return value;
  }
  if (typeof value === 'string') {
    const parsed = Date.parse(value);
    if (Number.isFinite(parsed)) {
      return parsed;
    }
  }
  throw new TypeError(name + ' must be a valid date-time.');
}

function makeTimezone(name: string): MacroTimezone {
  if (name.length === 0) {
    throw new TypeError('Timezone name must not be empty.');
  }
  if (name === 'UTC' || name === 'Etc/UTC' || name === 'Z') {
    return Object.freeze({ name: 'UTC', offsetMinutes: 0 });
  }
  new Intl.DateTimeFormat('en-US', { timeZone: name });
  return Object.freeze({ name, offsetMinutes: null });
}

function asTimezone(value: unknown, fallback: MacroTimezone | null): MacroTimezone | null {
  if (value === undefined || value === null) {
    return fallback;
  }
  if (typeof value === 'string') {
    return makeTimezone(value);
  }
  if (isRecord(value) && typeof value.name === 'string') {
    return typeof value.offsetMinutes === 'number'
      ? Object.freeze({ name: value.name, offsetMinutes: value.offsetMinutes })
      : makeTimezone(value.name);
  }
  throw new TypeError('tzinfo must be a timezone name, timezone object, or null.');
}

function offsetTimezone(value: string): MacroTimezone {
  if (value.toUpperCase() === 'Z') {
    return Object.freeze({ name: 'UTC', offsetMinutes: 0 });
  }
  const match = /^([+-])(\d{2}):?(\d{2})$/u.exec(value);
  if (match === null) {
    throw new TypeError('Timezone offset "' + value + '" is invalid.');
  }
  const amount = Number(match[2]) * 60 + Number(match[3]);
  return Object.freeze({
    name: 'UTC' + match[1] + match[2] + ':' + match[3],
    offsetMinutes: match[1] === '-' ? -amount : amount,
  });
}

function offsetMinutesAt(timezone: MacroTimezone, date: Date): number {
  if (timezone.offsetMinutes !== null) {
    return timezone.offsetMinutes;
  }
  const parts = zonedParts(date, timezone.name);
  const asUtc = Date.UTC(parts.year, parts.month - 1, parts.day, parts.hour, parts.minute, parts.second);
  return Math.round((asUtc - Math.floor(date.getTime() / 1_000) * 1_000) / 60_000);
}

function zonedParts(date: Date, timezone: string): DateParts {
  let formatter = formatterCache.get(timezone);
  if (formatter === undefined) {
    formatter = new Intl.DateTimeFormat('en-CA-u-ca-gregory-nu-latn', {
      timeZone: timezone,
      year: 'numeric',
      month: '2-digit',
      day: '2-digit',
      hour: '2-digit',
      minute: '2-digit',
      second: '2-digit',
      hourCycle: 'h23',
    });
    formatterCache.set(timezone, formatter);
  }
  const values = Object.fromEntries(formatter.formatToParts(date).map((part) => [part.type, part.value]));
  return {
    year: Number(values.year),
    month: Number(values.month),
    day: Number(values.day),
    hour: Number(values.hour),
    minute: Number(values.minute),
    second: Number(values.second),
    microsecond: date.getUTCMilliseconds() * 1_000,
  };
}

function utcParts(date: Date): DateParts {
  return {
    year: date.getUTCFullYear(),
    month: date.getUTCMonth() + 1,
    day: date.getUTCDate(),
    hour: date.getUTCHours(),
    minute: date.getUTCMinutes(),
    second: date.getUTCSeconds(),
    microsecond: date.getUTCMilliseconds() * 1_000,
  };
}

function localParts(date: Date): DateParts {
  return {
    year: date.getFullYear(),
    month: date.getMonth() + 1,
    day: date.getDate(),
    hour: date.getHours(),
    minute: date.getMinutes(),
    second: date.getSeconds(),
    microsecond: date.getMilliseconds() * 1_000,
  };
}

function validateDateParts(parts: DateParts): void {
  if (!Number.isSafeInteger(parts.year) || parts.year < 1 || parts.year > 9_999 ||
      !Number.isSafeInteger(parts.month) || parts.month < 1 || parts.month > 12 ||
      !Number.isSafeInteger(parts.day) || parts.day < 1 || parts.day > daysInMonth(parts.year, parts.month) ||
      !Number.isSafeInteger(parts.hour) || parts.hour < 0 || parts.hour > 23 ||
      !Number.isSafeInteger(parts.minute) || parts.minute < 0 || parts.minute > 59 ||
      !Number.isSafeInteger(parts.second) || parts.second < 0 || parts.second > 59 ||
      !Number.isSafeInteger(parts.microsecond) || parts.microsecond < 0 || parts.microsecond > 999_999) {
    throw new RangeError('Date-time fields are outside their supported ranges.');
  }
}

function daysInMonth(year: number, month: number): number {
  return new Date(Date.UTC(year, month, 0)).getUTCDate();
}

function isLeapYear(year: number): boolean {
  return year % 4 === 0 && (year % 100 !== 0 || year % 400 === 0);
}

function formatTime(hour: number, minute: number, second: number, microsecond: number, timespec: string): string {
  let output = twoDigits(hour) + ':' + twoDigits(minute);
  if (timespec !== 'hours' && timespec !== 'minutes') {
    output += ':' + twoDigits(second);
  }
  if (timespec === 'milliseconds') {
    output += '.' + String(Math.floor(microsecond / 1_000)).padStart(3, '0');
  } else if (timespec === 'microseconds' || (timespec === 'auto' && microsecond !== 0)) {
    output += '.' + String(microsecond).padStart(6, '0');
  } else if (!['auto', 'hours', 'minutes', 'seconds'].includes(timespec)) {
    throw new TypeError('Unsupported time precision "' + timespec + '".');
  }
  return output;
}

function formatOffset(minutes: number): string {
  const sign = minutes < 0 ? '-' : '+';
  const absolute = Math.abs(minutes);
  return sign + twoDigits(Math.floor(absolute / 60)) + ':' + twoDigits(absolute % 60);
}

function formatOffsetCompact(minutes: number): string {
  const sign = minutes < 0 ? '-' : '+';
  const absolute = Math.abs(minutes);
  return sign + twoDigits(Math.floor(absolute / 60)) + twoDigits(absolute % 60);
}

function monthIndex(value: string): number {
  const normalized = value.toLowerCase();
  const index = months.findIndex((month) =>
    month.toLowerCase() === normalized || month.slice(0, 3).toLowerCase() === normalized);
  if (index < 0) {
    throw new TypeError('Month "' + value + '" is invalid.');
  }
  return index;
}

function integerArgument(named: unknown, positional: unknown, name: string, fallback?: number): number {
  const value = named ?? positional ?? fallback;
  if (typeof value !== 'number' || !Number.isSafeInteger(value)) {
    throw new TypeError(name + ' must be an integer.');
  }
  return value;
}

function asInteger(value: unknown, name: string): number {
  const number = asNumber(value, name);
  if (!Number.isSafeInteger(number)) {
    throw new TypeError(name + ' must be a safe integer.');
  }
  return number;
}

function asNumber(value: unknown, name: string): number {
  if (typeof value !== 'number' || !Number.isFinite(value)) {
    throw new TypeError(name + ' must be a finite number.');
  }
  return value;
}

function asString(value: unknown, name: string): string {
  if (typeof value !== 'string') {
    throw new TypeError(name + ' must be a string.');
  }
  return value;
}

function isRecord(value: unknown): value is Readonly<Record<string, unknown>> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function twoDigits(value: number): string {
  return String(value).padStart(2, '0');
}

function padYear(value: number): string {
  return String(value).padStart(4, '0');
}

function longestFirst(left: string, right: string): number {
  return right.length - left.length;
}

function escapeRegExp(value: string): string {
  return value.split('').map((character) =>
    '.^$*+?()[]{}|\\'.includes(character) ? '\\' + character : character).join('');
}
