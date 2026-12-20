import { createInterface } from 'node:readline/promises';
import { stdin, stderr } from 'node:process';
import { stringify as stringifyYaml } from 'yaml';
import { Worker } from 'node:worker_threads';
import { parseAirflowDate } from './airflow-date.js';
import type { DagRunRecord, MetadataStore } from './storage/metadata-store.js';

export type Row = Readonly<Record<string, unknown>>;
export type Output = 'table' | 'json' | 'yaml' | 'plain';

export async function resolveDagRunIdentifier(
  store: MetadataStore, dagId: string, identifier: string,
): Promise<DagRunRecord | null> {
  const byId = await store.getDagRunRecord(dagId, identifier);
  if (byId !== null) return byId;
  let date: Date;
  try { date = parseAirflowDate(identifier, 'RUN_ID_OR_LOGICAL_DATE'); }
  catch { return null; }
  const matches = await store.listDagRunRecordsForLogicalDate(dagId, date.toISOString());
  if (matches.length > 1) throw new Error('Multiple runs have this logical date. Provide a run ID.');
  return matches[0] ?? null;
}

export async function matchRegularExpression(
  pattern: string, values: readonly string[], label: string,
): Promise<string[]> {
  if (pattern.length > 2000) throw new Error(label + ' regular expression must be at most 2000 characters.');
  try { new RegExp(pattern); } catch { throw new Error('Invalid ' + label + ' regular expression.'); }
  const worker = new Worker(new URL('./storage/partition-key-regex-worker.js', import.meta.url), { workerData: pattern });
  let timer: NodeJS.Timeout | undefined;
  try {
    const indices = await new Promise<number[]>((resolve, reject) => {
      timer = setTimeout(() => reject(new Error(label + ' regular expression exceeded its timeout.')), 5000);
      worker.once('message', resolve);
      worker.once('error', reject);
      worker.once('exit', (code) => { if (code !== 0) reject(new Error('Regular expression worker stopped.')); });
      worker.postMessage(values);
    });
    return indices.map((index) => values[index]!);
  } finally {
    if (timer !== undefined) clearTimeout(timer);
    await worker.terminate();
  }
}

export async function confirmAction(prompt: string, confirmed: boolean): Promise<void> {
  if (confirmed) return;
  if (!stdin.isTTY || !stderr.isTTY) throw new Error('Use --yes to confirm this operation.');
  const readline = createInterface({ input: stdin, output: stderr });
  try {
    const answer = await readline.question(prompt + ' [y/N] ');
    if (!/^y(?:es)?$/iu.test(answer.trim())) throw new Error('Operation cancelled.');
  } finally { readline.close(); }
}

export async function collectPages<T>(
  limit: number | undefined, offset: number,
  fetch: (limit: number, offset: number) => Promise<{ readonly items: readonly T[]; readonly totalEntries: number }>,
): Promise<T[]> {
  const items: T[] = [];
  while (limit === undefined || items.length < limit) {
    const page = await fetch(Math.min(500, limit === undefined ? 500 : limit - items.length), offset + items.length);
    items.push(...page.items);
    if (page.items.length === 0 || offset + items.length >= page.totalEntries) break;
  }
  return items;
}

export function requireArguments(arguments_: readonly string[], minimum: number, maximum: number): void {
  if (arguments_.length < minimum || arguments_.length > maximum || arguments_.some((value) => value.length === 0)) {
    throw new Error('Invalid arguments. Use --help for command usage.');
  }
}

export function integerOption(options: ReadonlyMap<string, string>, name: string): number | undefined {
  const value = options.get(name);
  if (value === undefined) return undefined;
  if (!/^\d+$/u.test(value) || !Number.isSafeInteger(Number(value))) throw new Error('--' + name + ' must be a non-negative safe integer.');
  return Number(value);
}

export function dateOption(options: ReadonlyMap<string, string>, name: string): Date | null {
  const value = options.get(name);
  return value === undefined ? null : parseAirflowDate(value, '--' + name);
}

export function commaList(value: string, name: string): string[] {
  const items = value.split(',').map((item) => item.trim());
  if (items.some((item) => item.length === 0)) throw new Error(name + ' must be a comma-separated list of values.');
  return [...new Set(items)];
}

export function validateColumns(columns: readonly string[], allowed: readonly string[]): void {
  for (const column of columns) if (!allowed.includes(column)) throw new Error('Unknown column "' + column + '".');
}

export function printRows(rows: readonly Row[], columns: readonly string[], output: Output): void {
  const selected = rows.map((row) => Object.fromEntries(columns.map((column) => [column, row[column] ?? null])));
  if (output === 'json') { console.log(JSON.stringify(selected, null, 2)); return; }
  if (output === 'yaml') { process.stdout.write(stringifyYaml(selected)); return; }
  const cell = (value: unknown): string => value == null ? '' : typeof value === 'object' ? JSON.stringify(value) : String(value);
  if (output === 'plain') {
    for (const row of selected) console.log(columns.map((column) => cell(row[column])).join('\t'));
    return;
  }
  const cells = selected.map((row) => columns.map((column) => cell(row[column]).replace(/[\r\n]+/gu, ' ')));
  const widths = columns.map((column, index) => Math.min(90, cells.reduce((width, row) => Math.max(width, row[index]!.length), column.length)));
  const line = (values: readonly string[]) => '| ' + values.map((value, index) => {
    const width = widths[index]!;
    const truncated = value.length > width ? value.slice(0, Math.max(0, width - 1)) + '…' : value;
    return truncated.padEnd(width);
  }).join(' | ') + ' |';
  const border = '+-' + widths.map((width) => '-'.repeat(width)).join('-+-') + '-+';
  console.log(border);
  console.log(line(columns));
  console.log(border);
  for (const row of cells) console.log(line(row));
  console.log(border);
}
