import { dateFromZonedParts } from './partition-mappers/temporal.js';

export function parseZonedDate(value: unknown, timezone: string, name: string): Date {
  if (typeof value !== 'string') throw new TypeError(name + ' must be an ISO date or timestamp.');
  const match = /^(\d{4})-(\d{2})-(\d{2})(?:[T ](\d{2}):(\d{2})(?::(\d{2})(?:\.(\d{1,6}))?)?(Z|[+-]\d{2}:?\d{2})?)?$/.exec(value);
  if (match === null) throw new TypeError(name + ' must be an ISO date or timestamp.');
  const parts = {
    year: Number(match[1]), month: Number(match[2]), day: Number(match[3]), hour: Number(match[4] ?? 0),
    minute: Number(match[5] ?? 0), second: Number(match[6] ?? 0),
    millisecond: Number((match[7] ?? '').padEnd(3, '0').slice(0, 3)),
  };
  const wall = new Date(0);
  wall.setUTCFullYear(parts.year, parts.month - 1, parts.day);
  wall.setUTCHours(parts.hour, parts.minute, parts.second, parts.millisecond);
  if (wall.getUTCFullYear() !== parts.year || wall.getUTCMonth() + 1 !== parts.month ||
      wall.getUTCDate() !== parts.day || wall.getUTCHours() !== parts.hour ||
      wall.getUTCMinutes() !== parts.minute || wall.getUTCSeconds() !== parts.second) {
    throw new TypeError(name + ' contains an invalid date or time.');
  }
  if (match[8] === undefined) return dateFromZonedParts(parts, timezone);
  const instant = new Date(value.replace(' ', 'T'));
  if (Number.isNaN(instant.getTime())) throw new TypeError(name + ' contains an invalid timezone offset.');
  return instant;
}
