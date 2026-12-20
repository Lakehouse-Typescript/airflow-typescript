// The template engine copies JavaScript objects into its runtime. Resource
// lookups therefore use callable functions so dynamically computed keys can
// be resolved as the template executes.
export function rewriteTemplateResourceExpressions(source: string): string {
  let result = '';
  let cursor = 0;
  while (cursor < source.length) {
    const opening = source.indexOf('{', cursor);
    if (opening < 0) return result + source.slice(cursor);
    result += source.slice(cursor, opening);
    const marker = source.slice(opening, opening + 2);
    if (marker !== '{{' && marker !== '{%' && marker !== '{#') {
      result += '{';
      cursor = opening + 1;
      continue;
    }
    const closing = marker === '{{' ? '}}' : marker === '{%' ? '%}' : '#}';
    const end = marker === '{#' ? source.indexOf(closing, opening + 2)
      : findOutsideQuotes(source, closing, opening + 2);
    if (end < 0) return result + source.slice(opening);
    const body = source.slice(opening + 2, end);
    result += marker + (marker === '{#' ? body : rewriteExpression(body)) + closing;
    cursor = end + 2;
    if (marker === '{%' && /^[-+]?\s*raw\s*[-+]?$/u.test(body)) {
      const endRaw = /\{%[-+]?\s*endraw\s*[-+]?%\}/gu;
      endRaw.lastIndex = cursor;
      const match = endRaw.exec(source);
      if (match === null) return result + source.slice(cursor);
      result += source.slice(cursor, match.index + match[0].length);
      cursor = match.index + match[0].length;
    }
  }
  return result;
}

function rewriteExpression(source: string): string {
  let result = '';
  let cursor = 0;
  while (cursor < source.length) {
    const char = source[cursor];
    if (char === '"' || char === "'") {
      const end = endOfQuotedString(source, cursor);
      result += source.slice(cursor, end);
      cursor = end;
      continue;
    }
    const previous = source[cursor - 1];
    const match = previous === undefined || !/[\w.]/u.test(previous)
      ? /^(?:var\s*\.\s*(value|json)|conn)(?!\w)/u.exec(source.slice(cursor)) : null;
    if (match !== null) {
      const name = match[1] === 'value' ? '__airflow_var_value'
        : match[1] === 'json' ? '__airflow_var_json' : '__airflow_conn';
      const after = cursor + match[0].length;
      const suffix = source.slice(after);
      const getter = /^\s*\.\s*get\s*\(/u.exec(suffix);
      const property = /^\s*\.\s*([A-Za-z_][A-Za-z0-9_]*)/u.exec(suffix);
      const bracket = /^\s*\[/u.exec(suffix);
      if (getter !== null) {
        result += name + '_get(';
        cursor = after + getter[0].length;
        continue;
      }
      if (property !== null) {
        result += name + '(' + JSON.stringify(property[1]) + ')';
        cursor = after + property[0].length;
        continue;
      }
      if (bracket !== null) {
        const start = after + bracket[0].length;
        const end = endOfBracket(source, start);
        if (end >= 0) {
          result += name + '(' + rewriteExpression(source.slice(start, end)) + ')';
          cursor = end + 1;
          continue;
        }
      }
    }
    result += char;
    cursor += 1;
  }
  return result;
}

function endOfQuotedString(source: string, start: number): number {
  const quote = source[start];
  for (let index = start + 1; index < source.length; index += 1) {
    if (source[index] === '\\') index += 1;
    else if (source[index] === quote) return index + 1;
  }
  return source.length;
}

function findOutsideQuotes(source: string, token: string, start: number): number {
  for (let index = start; index < source.length;) {
    if (source.startsWith(token, index)) return index;
    if (source[index] === '"' || source[index] === "'") index = endOfQuotedString(source, index);
    else index += 1;
  }
  return -1;
}

function endOfBracket(source: string, start: number): number {
  let depth = 1;
  for (let index = start; index < source.length;) {
    const char = source[index];
    if (char === '"' || char === "'") { index = endOfQuotedString(source, index); continue; }
    if (char === '[') depth += 1;
    if (char === ']' && --depth === 0) return index;
    index += 1;
  }
  return -1;
}
