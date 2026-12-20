import { randomUUID } from 'node:crypto';
import { open, readFile, rename, rm } from 'node:fs/promises';
import { basename, dirname, extname, join } from 'node:path';
import { stdin, stdout } from 'node:process';
import { parseEnv } from 'node:util';
import { parseDocument } from 'yaml';
import { cloneJsonValue } from './triggers.js';
import type { JsonValue } from './triggers.js';

export type AdminFileFormat = 'json' | 'yaml' | 'env';

export async function readAdminFile(
  path: string, formats: readonly AdminFileFormat[], requestedFormat?: AdminFileFormat,
): Promise<JsonValue> {
  const format = requestedFormat ?? adminFileFormat(path);
  if (!formats.includes(format)) throw new Error('This command does not support ' + format + ' files.');
  let contents: string;
  if (path === '-') {
    stdin.setEncoding('utf8');
    const chunks: string[] = [];
    for await (const chunk of stdin) chunks.push(String(chunk));
    contents = chunks.join('');
  } else {
    contents = await readFile(path, 'utf8');
  }
  try {
    if (format === 'json') return cloneJsonValue(JSON.parse(contents) as unknown, 'Imported data');
    if (format === 'env') return cloneJsonValue(parseEnv(contents), 'Imported data');
    const document = parseDocument(contents, { uniqueKeys: true, prettyErrors: false });
    if (document.errors.length > 0) throw new Error('Invalid YAML.');
    return cloneJsonValue(document.toJS({ maxAliasCount: 50 }) as unknown, 'Imported data');
  } catch {
    throw new Error('The ' + format + ' input is invalid.');
  }
}

export async function writeAdminJson(path: string, value: JsonValue): Promise<void> {
  await writeAdminText(path, JSON.stringify(value, null, 2) + '\n');
}

export async function writeAdminText(path: string, contents: string): Promise<void> {
  if (path === '-') {
    stdout.write(contents);
    return;
  }
  const temporary = join(dirname(path), '.' + basename(path) + '.' + randomUUID() + '.tmp');
  let created = false;
  try {
    const file = await open(temporary, 'wx', 0o600);
    created = true;
    try { await file.writeFile(contents, 'utf8'); }
    finally { await file.close(); }
    await rename(temporary, path);
    created = false;
  } finally {
    if (created) await rm(temporary, { force: true });
  }
}

export function adminFileFormat(path: string): AdminFileFormat {
  if (path === '-') return 'json';
  const extension = extname(path).toLowerCase();
  if (extension === '.json') return 'json';
  if (extension === '.yaml' || extension === '.yml') return 'yaml';
  if (extension === '.env' || basename(path).toLowerCase() === '.env') return 'env';
  throw new Error('Use a .json, .yaml, .yml, or .env file, or - for JSON on standard input.');
}

export function isAdminObject(value: JsonValue): value is Readonly<Record<string, JsonValue>> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}
