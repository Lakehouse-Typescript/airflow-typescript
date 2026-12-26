import { cliName } from './cli-name.js';
import { setTimeout as delay } from 'node:timers/promises';
import { sql } from 'kysely';
import { stringify as stringifyYaml } from 'yaml';
import { parseAdminOptions } from './admin-cli.js';
import type { CommandSpec } from './admin-cli.js';
import { integerOption, printRows, requireArguments } from './cli-common.js';
import { resolveMetadataDatabaseUrl } from './config.js';
import { createMetadataInspectionStore, createMetadataStore } from './storage/metadata-store.js';
import type { MetadataStore } from './storage/metadata-store.js';
import { getMetadataMigrationStatus } from './storage/migration-status.js';
import type { MetadataMigrationStatus } from './storage/migration-status.js';

const commands: Readonly<Record<string, CommandSpec>> = {
  check: { usage: 'check [--retry N] [--retry-delay SECONDS]', minimum: 0, maximum: 0,
    values: ['retry', 'retry-delay'] },
  'check-migrations': { usage: 'check-migrations [--migration-wait-timeout SECONDS]', minimum: 0, maximum: 0,
    values: ['migration-wait-timeout'] },
  migrate: { usage: 'migrate', minimum: 0, maximum: 0 },
};
const INSPECTION_TIMEOUT_MS = 5_000;

export async function runDatabaseCli(arguments_: readonly string[]): Promise<void> {
  const [command, ...rest] = arguments_;
  if (command === undefined || command === '--help' || command === '-h') {
    console.log(`Usage: ${cliName} db <command> [options]`);
    for (const spec of Object.values(commands)) console.log(`  ${cliName} db ` + spec.usage);
    console.log('All commands accept --database URL, --output table|json|yaml|plain, and --verbose.');
    return;
  }
  if (!Object.hasOwn(commands, command)) throw new Error('Unknown db command "' + command + '".');
  const spec = commands[command]!;
  if (rest.includes('--help') || rest.includes('-h')) {
    console.log(`Usage: ${cliName} db ` + spec.usage + ' [--database URL] [--output table|json|yaml|plain] [--verbose]');
    return;
  }
  const { options, positional } = parseAdminOptions(rest, { ...spec, values: [...(spec.values ?? []), 'output'] });
  requireArguments(positional, 0, 0);
  const output = options.get('output') ?? 'table';
  if (!['table', 'json', 'yaml', 'plain'].includes(output)) throw new Error('--output must be table, json, yaml, or plain.');
  const database = resolveMetadataDatabaseUrl(options.get('database'));
  if (database === 'sqlite:' || !/^(?:sqlite:|postgres(?:ql)?:\/\/)/u.test(database)) {
    throw new TypeError('Database URL must use sqlite:, postgres://, or postgresql://.');
  }
  if (command === 'check') {
    const retries = integerOption(options, 'retry') ?? 0;
    const retryDelay = secondsOption(options, 'retry-delay', 1);
    for (let attempt = 0; ; attempt++) {
      try {
        const dialect = await inspect(database, async (store) => {
          await sql`select 1 as healthy`.execute(store.db);
          return store.databaseDialect;
        });
        if (output === 'json') console.log(JSON.stringify({ status: 'healthy', dialect }, null, 2));
        else if (output === 'yaml') process.stdout.write(stringifyYaml({ status: 'healthy', dialect }));
        else printRows([{ status: 'healthy', dialect }], ['status', 'dialect'], output as 'table' | 'plain');
        return;
      } catch (error) {
        const detail = databaseFailureDetail(error);
        if (attempt >= retries) throw new Error('Could not check the metadata database (' + detail + ').', { cause: error });
        if (options.has('verbose')) console.error('Database check failed (' + detail + '). Retrying.');
        await delay(retryDelay * 1000);
      }
    }
  }
  if (command === 'check-migrations') {
    const timeout = secondsOption(options, 'migration-wait-timeout', 60) * 1000;
    const deadline = performance.now() + timeout;
    let lastStatus: MetadataMigrationStatus | undefined;
    let lastError: unknown;
    for (;;) {
      try {
        const inspectionTimeout = timeout === 0 ? INSPECTION_TIMEOUT_MS
          : Math.min(INSPECTION_TIMEOUT_MS, Math.max(1, Math.ceil(deadline - performance.now())));
        lastStatus = await inspect(database, getMetadataMigrationStatus, inspectionTimeout);
        if (lastStatus.state !== 'pending') break;
      } catch (error) {
        lastError = error;
        lastStatus = undefined;
      }
      const remaining = deadline - performance.now();
      if (timeout === 0 || remaining <= 0) break;
      if (options.has('verbose')) console.error(lastStatus === undefined
        ? 'Waiting for the metadata database (' + databaseFailureDetail(lastError) + ').' : 'Waiting for migrations.');
      await delay(Math.min(1000, remaining));
      if (performance.now() >= deadline) break;
    }
    if (lastStatus === undefined) {
      throw new Error('Could not inspect the metadata database (' + databaseFailureDetail(lastError) + ').', { cause: lastError });
    }
    printMigrationStatus(lastStatus, output);
    if (lastStatus.state !== 'current') process.exitCode = 1;
    return;
  }
  const store = createMetadataStore(database);
  try {
    if (options.has('verbose')) {
      const before = await getMetadataMigrationStatus(store);
      console.error('Pending migrations: ' + before.pending.length + '.');
    }
    await store.initialize();
    printMigrationStatus(await getMetadataMigrationStatus(store), output);
  } finally { await store.close(); }
}

async function inspect<T>(
  database: string, operation: (store: MetadataStore) => Promise<T>, timeoutMs = INSPECTION_TIMEOUT_MS,
): Promise<T> {
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), timeoutMs);
  let store: MetadataStore | undefined;
  try {
    store = createMetadataInspectionStore(database, { signal: controller.signal, timeoutMs });
    const result = await operation(store);
    controller.signal.throwIfAborted();
    return result;
  } catch (error) {
    if (controller.signal.aborted) throw new Error('Metadata database inspection timed out.', { cause: error });
    throw error;
  } finally {
    clearTimeout(timer);
    await store?.close();
  }
}

function secondsOption(options: ReadonlyMap<string, string>, name: string, fallback: number): number {
  const raw = options.get(name);
  if (raw === undefined) return fallback;
  const value = Number(raw);
  if (!/^\d+(?:\.\d+)?$/u.test(raw) || !Number.isFinite(value) || value * 1000 > 2_147_483_647) {
    throw new Error('--' + name + ' must be a non-negative number of seconds within the supported timer range.');
  }
  return value;
}

function databaseFailureDetail(error: unknown): string {
  let current = error;
  for (let depth = 0; depth < 5 && current instanceof Error; depth++) {
    if (current.message === 'Metadata database inspection timed out.') return 'timeout';
    const code = (current as NodeJS.ErrnoException).code;
    if (typeof code === 'string' && /^[A-Z0-9_]{2,32}$/u.test(code)) return code;
    current = current.cause;
  }
  return 'connection or query failed';
}

function printMigrationStatus(status: MetadataMigrationStatus, output: string): void {
  if (output === 'json') { console.log(JSON.stringify(status, null, 2)); return; }
  if (output === 'yaml') { process.stdout.write(stringifyYaml(status)); return; }
  printRows([{ state: status.state, applied: status.applied.length, pending: status.pending.length,
    unexpected: status.unexpected.length, problem: status.problem }],
  ['state', 'applied', 'pending', 'unexpected', 'problem'], output as 'table' | 'plain');
  if (status.pending.length > 0 || status.unexpected.length > 0) {
    printRows([
      ...status.pending.map((name) => ({ migration: name, state: 'pending' })),
      ...status.unexpected.map((name) => ({ migration: name, state: 'unexpected' })),
    ], ['migration', 'state'], output as 'table' | 'plain');
  }
}
