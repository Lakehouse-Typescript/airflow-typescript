import type { JsonValue } from './triggers.js';

export type SqlYamlDialect = 'postgres' | 'mysql' | 'sqlite';
export type SqlYamlParameters = readonly JsonValue[] | Readonly<Record<string, JsonValue>> | null;

type SqlPart = { readonly kind: 'code' | 'quoted' | 'comment'; readonly text: string };

// Keep SQL literals and comments intact when splitting statements or binding values.
function sqlParts(sql: string, dialect: SqlYamlDialect): SqlPart[] {
  const parts: SqlPart[] = [];
  let start = 0;
  let cursor = 0;
  const protectedPart = (end: number, kind: 'quoted' | 'comment'): void => {
    if (cursor > start) parts.push({ kind: 'code', text: sql.slice(start, cursor) });
    parts.push({ kind, text: sql.slice(cursor, end) });
    start = end;
    cursor = end;
  };
  while (cursor < sql.length) {
    const char = sql[cursor]!;
    const next = sql[cursor + 1];
    if ((char === '-' && next === '-' &&
        (dialect !== 'mysql' || cursor + 2 === sql.length || /\s/u.test(sql[cursor + 2]!))) ||
        (char === '#' && dialect === 'mysql')) {
      const newline = sql.indexOf('\n', cursor);
      protectedPart(newline < 0 ? sql.length : newline + 1, 'comment');
      continue;
    }
    if (char === '/' && next === '*') {
      let end = cursor + 2;
      let depth = 1;
      while (end < sql.length && depth > 0) {
        if (sql.startsWith('*/', end)) { depth -= 1; end += 2; }
        else if (dialect === 'postgres' && sql.startsWith('/*', end)) { depth += 1; end += 2; }
        else end += 1;
      }
      if (depth !== 0) throw new Error('Unterminated SQL comment.');
      protectedPart(end, 'comment');
      continue;
    }
    if (dialect === 'postgres' && char === '$' &&
        (cursor === 0 || !/[A-Za-z_0-9$]/u.test(sql[cursor - 1]!))) {
      const delimiter = /^\$(?:[A-Za-z_][A-Za-z_0-9]*)?\$/u.exec(sql.slice(cursor))?.[0];
      if (delimiter !== undefined) {
        const closing = sql.indexOf(delimiter, cursor + delimiter.length);
        if (closing < 0) throw new Error('Unterminated PostgreSQL dollar-quoted string.');
        protectedPart(closing + delimiter.length, 'quoted');
        continue;
      }
    }
    const bracket = dialect === 'sqlite' && char === '[';
    const quote = char === "'" || char === '"' || (char === '\x60' && dialect !== 'postgres') || bracket;
    if (quote) {
      const closing = bracket ? ']' : char;
      const backslash = dialect === 'mysql' ||
        (dialect === 'postgres' && char === "'" && cursor > 0 && /[eE]/u.test(sql[cursor - 1]!) &&
          (cursor < 2 || !/[A-Za-z_0-9$]/u.test(sql[cursor - 2]!)));
      let end = cursor + 1;
      let closed = false;
      while (end < sql.length) {
        if (backslash && sql[end] === '\\') { end += 2; continue; }
        if (sql[end] !== closing) { end += 1; continue; }
        if (!bracket && sql[end + 1] === closing) { end += 2; continue; }
        end += 1;
        closed = true;
        break;
      }
      if (!closed) throw new Error('Unterminated SQL quoted value.');
      protectedPart(end, 'quoted');
      continue;
    }
    cursor += 1;
  }
  if (start < sql.length) parts.push({ kind: 'code', text: sql.slice(start) });
  return parts;
}

export function splitSqlStatements(sql: string, dialect: SqlYamlDialect): string[] {
  const parts = sqlParts(sql, dialect);
  const code = parts.map((part) => part.kind === 'code' ? part.text : ' ').join('');
  if (/(?:^|;)\s*CREATE\b[^;]*\b(?:TRIGGER|FUNCTION|PROCEDURE|EVENT)\b[^;]*\bBEGIN\b/iu.test(code)) {
    throw new Error('SQL routine bodies must be supplied as individual list items without splitting.');
  }
  const statements: string[] = [];
  let current = '';
  let hasSql = false;
  const finish = (): void => {
    if (hasSql) statements.push(current.trim());
    current = '';
    hasSql = false;
  };
  for (const part of parts) {
    if (part.kind !== 'code') {
      current += part.text;
      if (part.kind === 'quoted') hasSql = true;
      continue;
    }
    const chunks = part.text.split(';');
    for (const [index, chunk] of chunks.entries()) {
      if (index > 0) finish();
      current += chunk;
      if (chunk.trim().length > 0) hasSql = true;
    }
  }
  finish();
  return statements;
}

export function bindSqlParameters(
  sql: string, parameters: SqlYamlParameters, dialect: SqlYamlDialect,
): { readonly sql: string; readonly parameters: SqlYamlParameters } {
  if (parameters === null) return { sql, parameters: null };
  const parts = sqlParts(sql, dialect);
  const pattern = /%(?:%|s|\([A-Za-z_][A-Za-z_0-9]*\)s)/gu;
  const hasFormat = parts.some((part) => part.kind === 'code' &&
    [...part.text.matchAll(pattern)].some((match) => match[0] !== '%%'));
  if (!hasFormat) {
    if (dialect !== 'sqlite' && !Array.isArray(parameters)) {
      return { sql, parameters: null };
    }
    return { sql, parameters };
  }
  const values: JsonValue[] = [];
  const positional = Array.isArray(parameters);
  const named = parameters as Readonly<Record<string, JsonValue>>;
  let index = 0;
  const result = parts.map((part) => {
    if (part.kind !== 'code') return part.text.replaceAll('%%', '%');
    return part.text.replace(pattern, (marker) => {
      if (marker === '%%') return '%';
      if (marker === '%s') {
        if (!positional || index >= parameters.length) throw new TypeError('SQL positional parameters do not match.');
        values.push((parameters as readonly JsonValue[])[index++]!);
      } else {
        const name = marker.slice(2, -2);
        if (positional || !Object.hasOwn(named, name)) throw new TypeError('SQL named parameter "' + name + '" is missing.');
        values.push(named[name]!);
      }
      return dialect === 'postgres' ? '$' + values.length : '?';
    });
  }).join('');
  if (positional && index !== parameters.length) throw new TypeError('SQL positional parameters do not match.');
  return { sql: result, parameters: values };
}
