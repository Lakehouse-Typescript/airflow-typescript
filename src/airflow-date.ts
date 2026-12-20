export function parseAirflowDate(value: unknown, name: string): Date {
  if (value instanceof Date && Number.isFinite(value.getTime())) return new Date(value);
  if (typeof value !== 'string' ||
      !/^\d{4}-\d{2}-\d{2}(?:[T ]\d{2}:\d{2}(?::\d{2}(?:\.\d{1,9})?)?(?:Z|[+-]\d{2}:?\d{2})?)?$/iu.test(value)) {
    throw new TypeError(name + ' must be an ISO date or timestamp.');
  }
  const normalized = value.replace(' ', 'T');
  const calendarDate = normalized.slice(0, 10);
  const day = new Date(calendarDate + 'T00:00:00.000Z');
  if (!Number.isFinite(day.getTime()) || day.toISOString().slice(0, 10) !== calendarDate ||
      (normalized.length > 10 && (Number(normalized.slice(11, 13)) > 23 ||
        Number(normalized.slice(14, 16)) > 59 ||
        (normalized[16] === ':' && Number(normalized.slice(17, 19)) > 59)))) {
    throw new TypeError(name + ' must be a valid timestamp.');
  }
  const date = new Date(normalized.length === 10 || /(?:Z|[+-]\d{2}:?\d{2})$/iu.test(normalized)
    ? normalized : normalized + 'Z');
  if (!Number.isFinite(date.getTime())) throw new TypeError(name + ' must be a valid timestamp.');
  return date;
}

export function formatAirflowTimestamp(value: Date): string {
  return value.toISOString().replace(/Z$/u, '+00:00');
}
