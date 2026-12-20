import { cloneJsonValue } from '../triggers.js';
import { isValidPartitionKey } from '../partition-key.js';
import type { JsonValue } from '../triggers.js';

export const WindowDirection = Object.freeze({
  BACKWARD: 'backward',
  FORWARD: 'forward',
} as const);

export type WindowDirection = (typeof WindowDirection)[keyof typeof WindowDirection];
export type WindowType = 'hour' | 'day' | 'week' | 'month' | 'quarter' | 'year' | 'segment' | 'custom';
export type DecodedPartitionValue = string | Date;
export type DecodedPartitionValueType = 'string' | 'date';

export type WindowDefinition =
  | { readonly type: 'custom'; readonly name: string; readonly direction: WindowDirection;
      readonly data: Readonly<Record<string, JsonValue>> }
  | { readonly type: 'hour'; readonly direction: WindowDirection }
  | { readonly type: 'day'; readonly direction: WindowDirection }
  | { readonly type: 'week'; readonly direction: WindowDirection }
  | { readonly type: 'month'; readonly direction: WindowDirection }
  | { readonly type: 'quarter'; readonly direction: WindowDirection }
  | { readonly type: 'year'; readonly direction: WindowDirection }
  | { readonly type: 'segment'; readonly direction: WindowDirection; readonly keys: readonly string[] };

export abstract class Window {
  static readonly Direction = WindowDirection;

  readonly type: WindowType;
  readonly direction: WindowDirection;
  abstract readonly expectedDecodedType: DecodedPartitionValueType;

  protected constructor(type: WindowType, direction: WindowDirection = WindowDirection.FORWARD) {
    if (direction !== WindowDirection.FORWARD && direction !== WindowDirection.BACKWARD) {
      throw new TypeError('Window direction must be forward or backward.');
    }
    this.type = type;
    this.direction = direction;
  }

  abstract toUpstream(periodStart: DecodedPartitionValue, timezone?: string): readonly DecodedPartitionValue[];
  toDefinition(): WindowDefinition {
    return serializeCustomWindow(this);
  }
}

export interface SerializablePartitionWindow extends Window {
  readonly windowType: string;
  serialize(): Readonly<Record<string, JsonValue>>;
}

export type PartitionWindowFactory = (
  data: Readonly<Record<string, JsonValue>>, direction: WindowDirection,
) => SerializablePartitionWindow;

const windowFactories = new Map<string, PartitionWindowFactory>();

export function registerPartitionWindow(type: string, factory: PartitionWindowFactory): void {
  validateWindowType(type);
  if (typeof factory !== 'function') throw new TypeError('Partition window factory must be a function.');
  const existing = windowFactories.get(type);
  if (existing !== undefined && existing !== factory) {
    throw new TypeError(`Partition window type "${type}" is already registered.`);
  }
  windowFactories.set(type, factory);
}

export function serializeWindow(window: Window): WindowDefinition {
  return window.type === 'custom' ? serializeCustomWindow(window) : window.toDefinition();
}

function serializeCustomWindow(window: Window): WindowDefinition {
  const custom = window as SerializablePartitionWindow;
  if (window.type !== 'custom' || typeof custom.serialize !== 'function') {
    throw new TypeError('Custom partition windows must define windowType and serialize().');
  }
  validateWindowType(custom.windowType);
  return Object.freeze({
    type: 'custom', name: custom.windowType, direction: custom.direction, data: cloneWindowData(custom.serialize()),
  });
}

function deserializeCustomWindow(
  definition: Extract<WindowDefinition, { readonly type: 'custom' }>,
): SerializablePartitionWindow {
  validateWindowType(definition.name);
  const factory = windowFactories.get(definition.name);
  if (factory === undefined) throw new Error(`Partition window type "${definition.name}" is not registered.`);
  const window = factory(cloneWindowData(definition.data), definition.direction);
  if (window === null || typeof window !== 'object' || window.type !== 'custom' ||
      window.windowType !== definition.name || window.direction !== definition.direction ||
      typeof window.serialize !== 'function' || typeof window.toUpstream !== 'function' ||
      !['string', 'date'].includes(window.expectedDecodedType)) {
    throw new TypeError(`Partition window factory "${definition.name}" must return a matching serializable window.`);
  }
  return window;
}

function cloneWindowData(data: unknown): Readonly<Record<string, JsonValue>> {
  if (data === null || typeof data !== 'object' || Array.isArray(data) ||
      ![Object.prototype, null].includes(Object.getPrototypeOf(data) as object | null)) {
    throw new TypeError('Custom partition window data must be a plain JSON object.');
  }
  return cloneJsonValue(data, 'Custom partition window data') as Readonly<Record<string, JsonValue>>;
}

function validateWindowType(type: string): void {
  if (typeof type !== 'string' || type.length === 0 || type.length > 250 || !/^[A-Za-z0-9_.-]+$/.test(type)) {
    throw new TypeError('Partition window type must be 1–250 characters using letters, numbers, ".", "_" or "-".');
  }
}

export class HourWindow extends Window {
  readonly expectedDecodedType = 'date' as const;

  constructor(options: { readonly direction?: WindowDirection } = {}) {
    super('hour', options.direction);
    Object.freeze(this);
  }

  toUpstream(periodStart: DecodedPartitionValue, _timezone = 'UTC'): readonly Date[] {
    return fixedSteps(requireDate(periodStart, 'HourWindow'), 60, 60_000, this.direction);
  }

  override toDefinition(): WindowDefinition {
    return Object.freeze({ type: 'hour', direction: this.direction });
  }
}

export class DayWindow extends Window {
  readonly expectedDecodedType = 'date' as const;

  constructor(options: { readonly direction?: WindowDirection } = {}) {
    super('day', options.direction);
    Object.freeze(this);
  }

  toUpstream(periodStart: DecodedPartitionValue, _timezone = 'UTC'): readonly Date[] {
    return fixedSteps(requireDate(periodStart, 'DayWindow'), 24, 60 * 60_000, this.direction);
  }

  override toDefinition(): WindowDefinition {
    return Object.freeze({ type: 'day', direction: this.direction });
  }
}

export class WeekWindow extends Window {
  readonly expectedDecodedType = 'date' as const;

  constructor(options: { readonly direction?: WindowDirection } = {}) {
    super('week', options.direction);
    Object.freeze(this);
  }

  toUpstream(periodStart: DecodedPartitionValue, _timezone = 'UTC'): readonly Date[] {
    return fixedSteps(requireDate(periodStart, 'WeekWindow'), 7, 24 * 60 * 60_000, this.direction);
  }

  override toDefinition(): WindowDefinition {
    return Object.freeze({ type: 'week', direction: this.direction });
  }
}

export class MonthWindow extends Window {
  readonly expectedDecodedType = 'date' as const;

  constructor(options: { readonly direction?: WindowDirection } = {}) {
    super('month', options.direction);
    Object.freeze(this);
  }

  toUpstream(periodStart: DecodedPartitionValue, timezone = 'UTC'): readonly Date[] {
    const date = requireMonthStart(periodStart, 'MonthWindow', timezone);
    const parts = getZonedParts(date, timezone);
    const length = new Date(Date.UTC(parts.year, parts.month, 0)).getUTCDate();
    return calendarSteps(date, length, (base, step) => addCalendarDays(base, step, timezone), this.direction, timezone);
  }

  override toDefinition(): WindowDefinition {
    return Object.freeze({ type: 'month', direction: this.direction });
  }
}

export class QuarterWindow extends Window {
  readonly expectedDecodedType = 'date' as const;

  constructor(options: { readonly direction?: WindowDirection } = {}) {
    super('quarter', options.direction);
    Object.freeze(this);
  }

  toUpstream(periodStart: DecodedPartitionValue, timezone = 'UTC'): readonly Date[] {
    const date = requireMonthStart(periodStart, 'QuarterWindow', timezone);
    if ((getZonedParts(date, timezone).month - 1) % 3 !== 0) {
      throw new RangeError('QuarterWindow requires a quarter-start date.');
    }
    return calendarSteps(date, 3, (base, step) => addCalendarMonths(base, step, timezone), this.direction, timezone);
  }

  override toDefinition(): WindowDefinition {
    return Object.freeze({ type: 'quarter', direction: this.direction });
  }
}

export class YearWindow extends Window {
  readonly expectedDecodedType = 'date' as const;

  constructor(options: { readonly direction?: WindowDirection } = {}) {
    super('year', options.direction);
    Object.freeze(this);
  }

  toUpstream(periodStart: DecodedPartitionValue, timezone = 'UTC'): readonly Date[] {
    const date = requireMonthStart(periodStart, 'YearWindow', timezone);
    if (getZonedParts(date, timezone).month !== 1) {
      throw new RangeError('YearWindow requires a year-start date.');
    }
    return calendarSteps(date, 12, (base, step) => addCalendarMonths(base, step, timezone), this.direction, timezone);
  }

  override toDefinition(): WindowDefinition {
    return Object.freeze({ type: 'year', direction: this.direction });
  }
}

export class SegmentWindow extends Window {
  readonly expectedDecodedType = 'string' as const;
  readonly keys: readonly string[];

  constructor(keys: readonly string[]) {
    super('segment');
    if (!Array.isArray(keys) || keys.length === 0) {
      throw new TypeError('SegmentWindow requires at least one partition key.');
    }
    const normalized = [...new Set(keys)];
    if (normalized.some((key) => !isValidPartitionKey(key))) {
      throw new TypeError('SegmentWindow keys must be non-empty strings of at most 250 characters.');
    }
    this.keys = Object.freeze(normalized);
    Object.freeze(this);
  }

  toUpstream(_periodStart: DecodedPartitionValue, _timezone = 'UTC'): readonly string[] {
    return this.keys;
  }

  override toDefinition(): WindowDefinition {
    return Object.freeze({ type: 'segment', direction: this.direction, keys: this.keys });
  }
}

export type BuiltInWindow =
  | HourWindow
  | DayWindow
  | WeekWindow
  | MonthWindow
  | QuarterWindow
  | YearWindow
  | SegmentWindow;

export function deserializeWindow(definition: WindowDefinition): Window {
  const options = { direction: definition.direction };
  switch (definition.type) {
    case 'custom':
      return deserializeCustomWindow(definition);
    case 'hour':
      return new HourWindow(options);
    case 'day':
      return new DayWindow(options);
    case 'week':
      return new WeekWindow(options);
    case 'month':
      return new MonthWindow(options);
    case 'quarter':
      return new QuarterWindow(options);
    case 'year':
      return new YearWindow(options);
    case 'segment':
      return new SegmentWindow(definition.keys);
  }
}

function fixedSteps(
  anchor: Date,
  count: number,
  stepMs: number,
  direction: WindowDirection,
): readonly Date[] {
  const base = direction === WindowDirection.BACKWARD
    ? anchor.getTime() - (count - 1) * stepMs
    : anchor.getTime();
  return Object.freeze(Array.from({ length: count }, (_value, index) => new Date(base + index * stepMs)));
}

function calendarSteps(
  anchor: Date,
  count: number,
  step: (base: Date, amount: number) => Date,
  direction: WindowDirection,
  timezone: string,
): readonly Date[] {
  validateTimezone(timezone);
  const base = direction === WindowDirection.BACKWARD ? step(anchor, -(count - 1)) : anchor;
  return Object.freeze(Array.from({ length: count }, (_value, index) => step(base, index)));
}

function requireDate(value: DecodedPartitionValue, windowName: string): Date {
  if (!(value instanceof Date) || Number.isNaN(value.getTime())) {
    throw new TypeError(windowName + ' requires a valid Date anchor.');
  }
  return value;
}

function requireMonthStart(value: DecodedPartitionValue, windowName: string, timezone: string): Date {
  const date = requireDate(value, windowName);
  if (getZonedParts(date, timezone).day !== 1) {
    throw new RangeError(windowName + ' requires a period start on day 1 of the month.');
  }
  return date;
}

interface ZonedDateParts {
  readonly year: number;
  readonly month: number;
  readonly day: number;
  readonly hour: number;
  readonly minute: number;
  readonly second: number;
  readonly millisecond: number;
}

const timezoneFormatters = new Map<string, Intl.DateTimeFormat>();

function getZonedParts(date: Date, timezone: string): ZonedDateParts {
  validateTimezone(timezone);
  let formatter = timezoneFormatters.get(timezone);
  if (formatter === undefined) {
    formatter = new Intl.DateTimeFormat('en-CA-u-ca-iso8601', {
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
  const parts = new Map(formatter.formatToParts(date).map((part) => [part.type, part.value]));
  return {
    year: Number(parts.get('year')),
    month: Number(parts.get('month')),
    day: Number(parts.get('day')),
    hour: Number(parts.get('hour')),
    minute: Number(parts.get('minute')),
    second: Number(parts.get('second')),
    millisecond: date.getUTCMilliseconds(),
  };
}

function addCalendarDays(date: Date, days: number, timezone: string): Date {
  const parts = getZonedParts(date, timezone);
  const shifted = new Date(Date.UTC(
    parts.year,
    parts.month - 1,
    parts.day + days,
    parts.hour,
    parts.minute,
    parts.second,
    parts.millisecond,
  ));
  return fromZonedParts(getZonedParts(shifted, 'UTC'), timezone);
}

function addCalendarMonths(date: Date, months: number, timezone: string): Date {
  const parts = getZonedParts(date, timezone);
  const totalMonths = parts.month - 1 + months;
  const shifted = new Date(Date.UTC(
    parts.year + Math.floor(totalMonths / 12),
    ((totalMonths % 12) + 12) % 12,
    parts.day,
    parts.hour,
    parts.minute,
    parts.second,
    parts.millisecond,
  ));
  return fromZonedParts(getZonedParts(shifted, 'UTC'), timezone);
}

function fromZonedParts(parts: ZonedDateParts, timezone: string): Date {
  const desiredWallTime = Date.UTC(
    parts.year,
    parts.month - 1,
    parts.day,
    parts.hour,
    parts.minute,
    parts.second,
    parts.millisecond,
  );
  let candidate = desiredWallTime;
  for (let iteration = 0; iteration < 5; iteration += 1) {
    const actual = getZonedParts(new Date(candidate), timezone);
    const actualWallTime = Date.UTC(
      actual.year,
      actual.month - 1,
      actual.day,
      actual.hour,
      actual.minute,
      actual.second,
      actual.millisecond,
    );
    const correction = desiredWallTime - actualWallTime;
    if (correction === 0) {
      return new Date(candidate);
    }
    candidate += correction;
  }
  return new Date(candidate);
}

const validatedTimezones = new Set<string>();

function validateTimezone(timezone: string): void {
  if (typeof timezone !== 'string' || timezone.length === 0) {
    throw new TypeError('Window timezone must be a non-empty string.');
  }
  if (validatedTimezones.has(timezone)) {
    return;
  }
  try {
    new Intl.DateTimeFormat('en-US', { timeZone: timezone }).resolvedOptions();
    validatedTimezones.add(timezone);
  } catch (error) {
    throw new TypeError('Invalid window timezone "' + timezone + '".', { cause: error });
  }
}

