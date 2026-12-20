import type { CalendarDelta, DeltaDuration } from './timetable/types.js';

export function durationMs(value: unknown, name: string): number {
  const duration = parseDuration(value, name, false);
  if (typeof duration !== 'number') throw new TypeError(name + ' must be an elapsed duration.');
  return duration;
}

export function parseDuration(value: unknown, name: string, calendar: boolean): DeltaDuration {
  if (typeof value === 'number') {
    const raw = value * 1_000;
    const milliseconds = Math.round(raw);
    const tolerance = Number.EPSILON * Math.max(1, Math.abs(raw)) * 2;
    if (!Number.isSafeInteger(milliseconds) || raw < 0 || Math.abs(raw - milliseconds) > tolerance) {
      throw new TypeError(name + ' must be a non-negative duration in whole milliseconds.');
    }
    return milliseconds;
  }
  if (typeof value !== 'string') throw new TypeError(name + ' must be a duration string or seconds.');
  const iso = /^P(?:(\d+)Y)?(?:(\d+)M)?(?:(\d+)W)?(?:(\d+)D)?(?:T(?=[\dHMS])(?:(\d+)H)?(?:(\d+)M)?(?:(\d+(?:\.\d{1,3})?)S)?)?$/.exec(value);
  let years = 0;
  let months = 0;
  let milliseconds: number;
  if (iso !== null && iso.slice(1).some((part) => part !== undefined)) {
    years = Number(iso[1] ?? 0);
    months = Number(iso[2] ?? 0);
    const seconds = Number(iso[3] ?? 0) * 604800 + Number(iso[4] ?? 0) * 86400 +
      Number(iso[5] ?? 0) * 3600 + Number(iso[6] ?? 0) * 60;
    milliseconds = seconds * 1_000 + secondsToMilliseconds(iso[7]);
  } else {
    const shorthand = /^(?=\d)(?:(\d+)w)?(?:(\d+)d)?(?:(\d+)h)?(?:(\d+)m)?(?:(\d+(?:\.\d{1,3})?)s)?$/.exec(value);
    if (shorthand === null) throw new TypeError(name + ' contains an invalid duration.');
    const seconds = Number(shorthand[1] ?? 0) * 604800 + Number(shorthand[2] ?? 0) * 86400 +
      Number(shorthand[3] ?? 0) * 3600 + Number(shorthand[4] ?? 0) * 60;
    milliseconds = seconds * 1_000 + secondsToMilliseconds(shorthand[5]);
  }
  if (![years, months, milliseconds].every(Number.isSafeInteger)) throw new TypeError(name + ' is too large.');
  if (years !== 0 || months !== 0) {
    if (!calendar) throw new TypeError(name + ' cannot contain months or years.');
    return { years, months, milliseconds } satisfies CalendarDelta;
  }
  return milliseconds;
}

function secondsToMilliseconds(value: string | undefined): number {
  const [seconds = '0', fraction = ''] = (value ?? '0').split('.');
  return Number(seconds) * 1_000 + Number(fraction.padEnd(3, '0'));
}
