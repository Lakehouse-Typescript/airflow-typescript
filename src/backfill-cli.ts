import { cliName } from './cli-name.js';
import { readAdminFile, isAdminObject } from './admin-cli-files.js';
import { parseAdminOptions } from './admin-cli.js';
import type { CommandSpec } from './admin-cli.js';
import { loadAirflowPluginsFromConfig } from './airflow-plugin.js';
import { planBackfillRuns } from './backfill.js';
import type { BackfillOptions, BackfillRecord, BackfillReprocessBehavior } from './backfill.js';
import { collectPages, confirmAction, integerOption, printRows, requireArguments } from './cli-common.js';
import type { Output } from './cli-common.js';
import { getAirflowConfigBoolean } from './config.js';
import { resolveParamValues } from './params.js';
import { createMetadataStore } from './storage/metadata-store.js';
import type { BackfillDagRunRecord, MetadataStore } from './storage/metadata-store.js';
import { cloneJsonValue } from './triggers.js';
import { parseZonedDate } from './zoned-date.js';

const commands: Readonly<Record<string, CommandSpec>> = {
  create: {
    usage: 'create --dag-id ID --from-date DATE --to-date DATE [options]', minimum: 0, maximum: 0,
    values: ['dag-id', 'from-date', 'to-date', 'dag-run-conf', 'dag-run-conf-file', 'max-active-runs', 'reprocess-behavior'],
    flags: ['dry-run', 'run-backwards', 'run-on-latest-version', 'no-run-on-latest-version', 'drain-dag', 'yes'],
  },
  list: { usage: 'list DAG_ID [--limit N] [--offset N] [--order-by id|-id] [--show-conf]', minimum: 1, maximum: 1,
    values: ['limit', 'offset', 'order-by'], flags: ['show-conf'] },
  get: { usage: 'get ID [--show-conf]', minimum: 1, maximum: 1, flags: ['show-conf'] },
  'list-runs': { usage: 'list-runs ID [--limit N] [--offset N] [--order-by sort_ordinal|-sort_ordinal|id|-id]',
    minimum: 1, maximum: 1, values: ['limit', 'offset', 'order-by'] },
  pause: { usage: 'pause ID', minimum: 1, maximum: 1 },
  unpause: { usage: 'unpause ID', minimum: 1, maximum: 1 },
  cancel: { usage: 'cancel ID [--yes]', minimum: 1, maximum: 1, flags: ['yes'] },
};

const backfillColumns = ['id', 'dag_id', 'from_date', 'to_date', 'state', 'is_paused', 'reprocess_behavior',
  'max_active_runs', 'run_backwards', 'run_on_latest_version', 'created_at', 'updated_at', 'completed_at'];
const runColumns = ['id', 'backfill_id', 'dag_id', 'dag_run_id', 'logical_date', 'partition_key', 'partition_date',
  'sort_ordinal', 'exception_reason', 'dag_run_state'];

export async function runBackfillCli(arguments_: readonly string[]): Promise<void> {
  const [command, ...rest] = arguments_;
  if (command === undefined || command === '--help' || command === '-h') {
    console.log(`Usage: ${cliName} backfill <command> [options]`);
    for (const spec of Object.values(commands)) console.log(`  ${cliName} backfill ` + spec.usage);
    console.log('Create options include --dry-run, --dag-run-conf JSON, --dag-run-conf-file FILE,');
    console.log('--max-active-runs N, --reprocess-behavior none|failed|completed, --run-backwards,');
    console.log('--run-on-latest-version, --no-run-on-latest-version, and --drain-dag.');
    console.log('All commands accept --output table|json|yaml|plain, --database URL, and --provider-config MODULE.');
    return;
  }
  if (!Object.hasOwn(commands, command)) throw new Error('Unknown backfill command "' + command + '".');
  const spec = commands[command]!;
  if (rest.includes('--help') || rest.includes('-h')) {
    console.log(`Usage: ${cliName} backfill ` + spec.usage + ' [--output table|json|yaml|plain] [--database URL] [--provider-config MODULE]');
    if (command === 'create') console.log('Create options include --dry-run, --dag-run-conf JSON, --dag-run-conf-file FILE, --max-active-runs N, --reprocess-behavior none|failed|completed, --run-backwards, --run-on-latest-version, --no-run-on-latest-version, and --drain-dag.');
    return;
  }
  const { options, positional } = parseAdminOptions(rest, { ...spec, values: [...(spec.values ?? []), 'output'] });
  requireArguments(positional, spec.minimum, spec.maximum);
  const output = options.get('output') ?? 'table';
  if (!['table', 'json', 'yaml', 'plain'].includes(output)) throw new Error('--output must be table, json, yaml, or plain.');
  const limit = integerOption(options, 'limit');
  const offset = integerOption(options, 'offset') ?? 0;
  const id = command === 'create' || command === 'list' ? undefined : parseId(positional[0]!);
  if (command === 'create') validateCreateOptions(options);
  if (command === 'list' && options.has('order-by') && !['id', '-id'].includes(options.get('order-by')!)) {
    throw new Error('--order-by must be id or -id.');
  }
  if (command === 'list-runs' && options.has('order-by') &&
      !['sort_ordinal', '-sort_ordinal', 'id', '-id'].includes(options.get('order-by')!)) {
    throw new Error('--order-by must be sort_ordinal, -sort_ordinal, id, or -id.');
  }
  await loadAirflowPluginsFromConfig(options.get('provider-config'));
  const store = createMetadataStore(options.get('database'));
  try {
    await store.initialize();
    if (command === 'create') {
      await createBackfill(store, options, output as Output);
      return;
    }
    if (command === 'list') {
      const dagId = positional[0]!;
      if (await store.getDagDefinitionRecord(dagId) === null) throw new Error('DAG "' + dagId + '" was not found.');
      const rows = await collectPages(limit, offset, (pageLimit, pageOffset) => store.listBackfills(dagId, {
        limit: pageLimit, offset: pageOffset, orderBy: [options.get('order-by') ?? '-id'],
      }));
      printBackfills(rows, options.has('show-conf'), output as Output);
      return;
    }
    const backfill = await store.getBackfillRecord(id!);
    if (backfill === null) throw new Error('Backfill "' + id + '" was not found.');
    if (command === 'get') {
      printBackfills([backfill], options.has('show-conf'), output as Output);
    } else if (command === 'list-runs') {
      const rows = await collectPages(limit, offset, (pageLimit, pageOffset) => store.listBackfillDagRunRecords(id!, {
        limit: pageLimit, offset: pageOffset, orderBy: [options.get('order-by') ?? 'sort_ordinal'],
      }));
      printRows(rows.map(backfillRunRow), runColumns, output as Output);
    } else {
      if (command === 'cancel') {
        await confirmAction('Cancel backfill "' + id + '"?', options.has('yes'));
        const cancelled = await store.cancelBackfill(id!);
        if (cancelled === null) throw new Error('Backfill "' + id + '" was not found.');
        printBackfills([cancelled], false, output as Output);
      } else {
        if (!await store.setBackfillPaused(id!, command === 'pause')) throw new Error('Backfill is no longer active.');
        const updated = await store.getBackfillRecord(id!);
        if (updated === null) throw new Error('Backfill "' + id + '" was not found.');
        printBackfills([updated], false, output as Output);
      }
    }
  } finally { await store.close(); }
}

function validateCreateOptions(options: ReadonlyMap<string, string>): void {
  for (const name of ['dag-id', 'from-date', 'to-date']) {
    if (!options.get(name)) throw new Error('--' + name + ' is required.');
  }
  if (options.has('dag-run-conf') && options.has('dag-run-conf-file')) {
    throw new Error('Choose --dag-run-conf or --dag-run-conf-file.');
  }
  if (options.has('run-on-latest-version') && options.has('no-run-on-latest-version')) {
    throw new Error('Choose one run version option.');
  }
  const behavior = options.get('reprocess-behavior') ?? 'none';
  if (!['none', 'failed', 'completed'].includes(behavior)) throw new Error('--reprocess-behavior must be none, failed, or completed.');
  if (integerOption(options, 'max-active-runs') === 0) throw new Error('--max-active-runs must be positive.');
}

async function createBackfill(store: MetadataStore, options: ReadonlyMap<string, string>, output: Output): Promise<void> {
  const dagId = options.get('dag-id')!;
  const dag = await store.getDagDefinitionRecord(dagId);
  if (dag === null) throw new Error('DAG "' + dagId + '" was not found.');
  const from = options.get('from-date')!;
  const to = options.get('to-date')!;
  const fromDate = parseZonedDate(from, dag.definition.timezone, '--from-date');
  const toDate = parseZonedDate(to, dag.definition.timezone, '--to-date');
  const conf = await readRunConf(options);
  if (getAirflowConfigBoolean('core', 'dag_run_conf_overrides_params') ?? true) resolveParamValues(dag.definition.params ?? {}, conf);
  const behavior = (options.get('reprocess-behavior') ?? 'none') as BackfillReprocessBehavior;
  const runOnLatestVersion = options.has('run-on-latest-version') ? true : options.has('no-run-on-latest-version') ? false
    : dag.definition.rerunWithLatestVersion ?? getAirflowConfigBoolean('core', 'rerun_with_latest_version') ?? true;
  const backfillOptions: BackfillOptions = {
    dagId, fromDate, toDate, dagRunConf: conf, reprocessBehavior: behavior,
    maxActiveRuns: integerOption(options, 'max-active-runs') ?? 10,
    runBackwards: options.has('run-backwards'), runOnLatestVersion, drainDag: options.has('drain-dag'),
  };
  const runs = planBackfillRuns(dag.definition, fromDate, toDate, backfillOptions.runBackwards, new Date(), behavior, {
    earliest: wallDate(from), latest: wallDate(to),
  });
  if (options.has('dry-run')) {
    const eligible = await store.previewBackfill(dagId, runs, behavior);
    printRows(eligible.map((run) => ({ logical_date: run.logicalDate?.toISOString() ?? null,
      partition_key: run.partitionKey ?? null, partition_date: run.partitionDate?.toISOString() ?? null })),
    ['logical_date', 'partition_key', 'partition_date'], output);
    return;
  }
  if (backfillOptions.drainDag) await confirmAction('Drain DAG "' + dagId + '" while creating the backfill?', options.has('yes'));
  const backfill = await store.createBackfill(backfillOptions, runs);
  printBackfills([backfill], false, output);
}

async function readRunConf(options: ReadonlyMap<string, string>): Promise<Readonly<Record<string, unknown>>> {
  let value: ReturnType<typeof cloneJsonValue>;
  const file = options.get('dag-run-conf-file');
  if (file !== undefined) value = await readAdminFile(file, ['json'], 'json');
  else {
    try { value = cloneJsonValue(JSON.parse(options.get('dag-run-conf') ?? '{}') as unknown, 'DAG run configuration'); }
    catch { throw new Error('--dag-run-conf must contain a JSON object.'); }
  }
  if (!isAdminObject(value)) throw new Error('DAG run configuration must be a JSON object.');
  return value;
}

function wallDate(value: string): Date {
  const normalized = value.replace(' ', 'T');
  const wall = normalized.length === 10 ? normalized : /(?:Z|[+-]\d{2}:?\d{2})$/iu.test(normalized)
    ? normalized.replace(/(?:Z|[+-]\d{2}:?\d{2})$/iu, 'Z') : normalized + 'Z';
  return new Date(wall);
}

function parseId(value: string): number {
  if (!/^[1-9]\d*$/u.test(value) || !Number.isSafeInteger(Number(value))) throw new Error('Backfill ID must be a positive safe integer.');
  return Number(value);
}

function printBackfills(backfills: readonly BackfillRecord[], showConf: boolean, output: Output): void {
  const columns = showConf ? [...backfillColumns, 'dag_run_conf'] : backfillColumns;
  printRows(backfills.map((backfill) => ({
    id: backfill.id, dag_id: backfill.dagId, from_date: backfill.fromDate.toISOString(), to_date: backfill.toDate.toISOString(),
    state: backfill.state, is_paused: backfill.isPaused, reprocess_behavior: backfill.reprocessBehavior,
    max_active_runs: backfill.maxActiveRuns, run_backwards: backfill.runBackwards,
    run_on_latest_version: backfill.runOnLatestVersion, created_at: backfill.createdAt.toISOString(),
    updated_at: backfill.updatedAt.toISOString(), completed_at: backfill.completedAt?.toISOString() ?? null,
    ...(showConf ? { dag_run_conf: backfill.dagRunConf } : {}),
  })), columns, output);
}

function backfillRunRow(run: BackfillDagRunRecord): Record<string, unknown> {
  return { id: run.id, backfill_id: run.backfillId, dag_id: run.dagId, dag_run_id: run.dagRunId,
    logical_date: run.logicalDate?.toISOString() ?? null, partition_key: run.partitionKey,
    partition_date: run.partitionDate?.toISOString() ?? null, sort_ordinal: run.sortOrdinal,
    exception_reason: run.exceptionReason, dag_run_state: run.dagRunState };
}
