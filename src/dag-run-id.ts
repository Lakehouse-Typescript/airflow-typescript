import { randomInt } from 'node:crypto';
import { getAirflowConfigBoolean, getAllowedRunIdPattern } from './config.js';
import type { DagRunType } from './types.js';
import { DagRunIdError } from './error-definitions.js';


const defaultRunIdPattern = /^(?:manual|scheduled|asset_triggered)__\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\+00:00$/u;
const runTypes: readonly DagRunType[] = [
  'manual', 'scheduled', 'backfill', 'asset_triggered', 'operator_triggered', 'asset_materialization',
];
let cachedPattern: { readonly source: string; readonly pattern: RegExp } | null = null;

export { DagRunIdError } from './error-definitions.js';

export function hasDisallowedDoubleDots(value: string): boolean {
  return value.includes('..') && !(getAirflowConfigBoolean('core', 'allow_double_dot_in_ids') ?? false);
}

export function validateDagRunId(runType: DagRunType, value: unknown): asserts value is string {
  if (typeof value !== 'string' || value.length === 0 || [...value].length > 250) {
    throw new DagRunIdError('DAG run ID must be a string of 1 through 250 characters.');
  }
  if (hasDisallowedDoubleDots(value)) {
    throw new DagRunIdError('DAG run ID must not contain consecutive dots.');
  }
  if (!defaultRunIdPattern.test(value)) {
    const source = getAllowedRunIdPattern();
    if (source.length === 0 || !matchesRunIdPattern(source, value)) {
      throw new DagRunIdError('DAG run ID must match the configured allowed run ID pattern.');
    }
  }
  if (runType === 'manual') {
    const reservedType = runTypes.find((type) => type !== 'manual' && value.startsWith(type + '__'));
    if (reservedType !== undefined) {
      throw new DagRunIdError('A manual DAG run cannot use an ID reserved for ' + reservedType + ' runs.');
    }
  }
}

function matchesRunIdPattern(source: string, value: string): boolean {
  if (cachedPattern?.source !== source) {
    try {
      cachedPattern = { source, pattern: compileRunIdPattern(source) };
    } catch (error) {
      throw new TypeError('AIRFLOW__SCHEDULER__ALLOWED_RUN_ID_PATTERN must be a valid regular expression.', { cause: error });
    }
  }
  return cachedPattern.pattern.exec(value)?.index === 0;
}

function compileRunIdPattern(source: string): RegExp {
  const flags = new Set(['u']);
  let verbose = false;
  let pattern = source;
  let leadingFlags: RegExpExecArray | null;
  while ((leadingFlags = /^\(\?([imsux]+)\)/u.exec(pattern)) !== null) {
    for (const flag of leadingFlags[1]!) {
      if (flag === 'x') verbose = true;
      else flags.add(flag);
    }
    pattern = pattern.slice(leadingFlags[0].length);
  }
  let translated = '';
  let inClass = false;
  for (let index = 0; index < pattern.length; index += 1) {
    const char = pattern[index]!;
    if (char === '\\' && index + 1 < pattern.length) {
      const next = pattern[++index]!;
      if (!inClass && next === 'A') translated += '(?<![\\s\\S])';
      else if (!inClass && next === 'Z') translated += '(?![\\s\\S])';
      else if (next === '#' || /[ \t\n\r\f\v]/u.test(next)) {
        translated += '\\u' + next.charCodeAt(0).toString(16).padStart(4, '0');
      } else translated += '\\' + next;
      continue;
    }
    if (inClass) {
      translated += char;
      if (char === ']') inClass = false;
      continue;
    }
    if (char === '[') {
      inClass = true;
      translated += char;
      continue;
    }
    if (verbose && /[ \t\n\r\f\v]/u.test(char)) continue;
    if (verbose && char === '#') {
      while (index + 1 < pattern.length && pattern[index + 1] !== '\n') index += 1;
      continue;
    }
    if (char === '(') {
      const group = /^\(\?P<([A-Za-z_][A-Za-z0-9_]*)>/u.exec(pattern.slice(index));
      const reference = /^\(\?P=([A-Za-z_][A-Za-z0-9_]*)\)/u.exec(pattern.slice(index));
      if (group !== null || reference !== null) {
        const match = (group ?? reference)!;
        translated += group !== null ? '(?<' + match[1] + '>' : '\\k<' + match[1] + '>';
        index += match[0].length - 1;
        continue;
      }
    }
    translated += char;
  }
  return new RegExp(translated, [...flags].join(''));
}

export function formatDagRunIdTimestamp(date: Date): string {
  return date.toISOString().replace(/\.(\d{3})Z$/u, (_match, milliseconds: string) =>
    milliseconds === '000' ? '+00:00' : '.' + milliseconds + '000+00:00');
}

export function createRunIdSuffix(): string {
  const alphabet = 'abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789';
  return Array.from({ length: 8 }, () => alphabet.charAt(randomInt(alphabet.length))).join('');
}

export function generateDagRunId(runType: DagRunType, runAfter: Date, logicalDate: Date | null): string {
  const suffix = logicalDate === null ? '_' + createRunIdSuffix() : '';
  return runType + '__' + formatDagRunIdTimestamp(runAfter) + suffix;
}
