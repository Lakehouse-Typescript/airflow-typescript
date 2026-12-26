import { cliName } from './cli-name.js';
import { parseAirflowDate } from './airflow-date.js';
import { readAdminFile, isAdminObject } from './admin-cli-files.js';
import { parseAdminOptions } from './admin-cli.js';
import type { CommandSpec } from './admin-cli.js';
import { loadAirflowPluginsFromConfig } from './airflow-plugin.js';
import { resolveAssetMaterializer } from './asset-materialization-service.js';
import { redactAssetExtra } from './asset-redaction.js';
import { collectPages, commaList, confirmAction, integerOption, printRows, requireArguments, validateColumns } from './cli-common.js';
import type { Output } from './cli-common.js';
import { createAssetMaterializationDagRun } from './manual-dag-run-service.js';
import { createMetadataStore } from './storage/metadata-store.js';
import type { AssetRecord, MetadataStore } from './storage/metadata-store.js';
import { cloneJsonValue } from './triggers.js';
import type { JsonValue } from './triggers.js';

const commands: Readonly<Record<string, CommandSpec>> = {
  list: { usage: 'list [filters] [--limit N] [--offset N] [--columns A,B]', minimum: 0, maximum: 0,
    values: ['name-pattern', 'name-prefix-pattern', 'uri', 'uri-pattern', 'uri-prefix-pattern', 'dag-ids',
      'order-by', 'limit', 'offset', 'columns'], flags: ['include-inactive'] },
  details: { usage: 'details [ID | --name NAME | --uri URI]', minimum: 0, maximum: 1, values: ['name', 'uri'] },
  materialize: {
    usage: 'materialize [ID | --name NAME | --uri URI] [options]', minimum: 0, maximum: 1,
    values: ['name', 'uri', 'dag-run-id', 'logical-date', 'run-after', 'data-interval-start', 'data-interval-end',
      'partition-key', 'conf', 'conf-file', 'note', 'bundle-version'], flags: ['drain-dag', 'yes'],
  },
};

const listColumns = ['id', 'name', 'uri', 'created_at', 'updated_at'];
const runColumns = ['dag_id', 'dag_run_id', 'run_type', 'state', 'logical_date', 'run_after', 'partition_key', 'partition_date'];

export async function runAssetCli(arguments_: readonly string[]): Promise<void> {
  const [inputCommand, ...rest] = arguments_;
  if (inputCommand === undefined || inputCommand === '--help' || inputCommand === '-h') {
    console.log(`Usage: ${cliName} assets <command> [options]`);
    for (const spec of Object.values(commands)) console.log(`  ${cliName} assets ` + spec.usage);
    console.log('The get command is an alias for details. All commands accept --output, --database, and --provider-config.');
    console.log('Use --help after a command to see its options.');
    return;
  }
  const command = inputCommand === 'get' ? 'details' : inputCommand;
  if (!Object.hasOwn(commands, command)) throw new Error('Unknown assets command "' + inputCommand + '".');
  const spec = commands[command]!;
  if (rest.includes('--help') || rest.includes('-h')) {
    console.log(`Usage: ${cliName} assets ` + spec.usage + ' [--output table|json|yaml|plain] [--database URL]');
    if (command === 'list') console.log('Filters include --name-pattern, --name-prefix-pattern, --uri, --uri-pattern, --uri-prefix-pattern, --dag-ids A,B, --order-by A,B, and --include-inactive.');
    if (command === 'materialize') console.log('Options include --dag-run-id, --logical-date, --run-after, --data-interval-start, --data-interval-end, --partition-key, --conf JSON, --conf-file FILE, --note, --bundle-version, --drain-dag, and --yes.');
    return;
  }
  const { options, positional } = parseAdminOptions(rest, { ...spec, values: [...(spec.values ?? []), 'output'] });
  requireArguments(positional, spec.minimum, spec.maximum);
  const output = options.get('output') ?? 'table';
  if (!['table', 'json', 'yaml', 'plain'].includes(output)) throw new Error('--output must be table, json, yaml, or plain.');
  if (command !== 'list' && Number(positional.length > 0) + Number(options.has('name')) + Number(options.has('uri')) !== 1) {
    throw new Error('Choose one asset ID, --name, or --uri.');
  }
  const id = positional[0] === undefined ? undefined : parseAssetId(positional[0]);
  if (options.has('conf') && options.has('conf-file')) throw new Error('Choose --conf or --conf-file.');
  await loadAirflowPluginsFromConfig(options.get('provider-config'));
  const store = createMetadataStore(options.get('database'));
  try {
    await store.initialize();
    if (command === 'list') {
      const limit = integerOption(options, 'limit');
      const offset = integerOption(options, 'offset') ?? 0;
      const columns = options.has('columns') ? commaList(options.get('columns')!, '--columns') : ['id', 'name', 'uri'];
      validateColumns(columns, listColumns);
      const rows = await collectPages(limit, offset, (pageLimit, pageOffset) => store.listAssets({
        limit: pageLimit, offset: pageOffset, onlyActive: !options.has('include-inactive'),
        ...(options.has('name-pattern') ? { namePattern: options.get('name-pattern')! } : {}),
        ...(options.has('name-prefix-pattern') ? { namePrefixPattern: options.get('name-prefix-pattern')! } : {}),
        ...(options.has('uri') ? { uri: [options.get('uri')!] } : {}),
        ...(options.has('uri-pattern') ? { uriPattern: options.get('uri-pattern')! } : {}),
        ...(options.has('uri-prefix-pattern') ? { uriPrefixPattern: options.get('uri-prefix-pattern')! } : {}),
        ...(options.has('dag-ids') ? { dagIds: commaList(options.get('dag-ids')!, '--dag-ids') } : {}),
        ...(options.has('order-by') ? { orderBy: commaList(options.get('order-by')!, '--order-by') } : {}),
      }));
      printRows(rows.map(assetRow), columns, output as Output);
      return;
    }
    const asset = await selectAsset(store, id, options);
    if (command === 'details') {
      const [references, aliases, metadata] = await Promise.all([
        store.listAssetDagReferencesForUris([asset.uri]), store.listAssetAliasesForAssetUris([asset.uri]),
        store.getAssetResponseMetadataForUris([asset.uri]),
      ]);
      const detail = metadata.get(asset.uri);
      const row = { ...assetRow(asset), extra: redactAssetExtra(asset.extra, true),
        aliases: (aliases.get(asset.uri) ?? []).map((alias) => ({ id: alias.assetAliasId, name: alias.name })),
        references: references.map((reference) => ({ dag_id: reference.dagId, task_id: reference.taskId,
          kind: reference.kind, team_name: reference.teamName })),
        watchers: (detail?.watchers ?? []).map((watcher) => ({ name: watcher.name, trigger_id: watcher.triggerId })),
        last_asset_event: detail?.lastEvent == null ? null : { id: detail.lastEvent.id, timestamp: detail.lastEvent.timestamp.toISOString() },
      };
      printRows([row], Object.keys(row), output as Output);
      return;
    }
    const producer = await resolveAssetMaterializer(store, asset.assetId);
    const date = (name: string) => options.has(name) ? parseAirflowDate(options.get(name), '--' + name) : null;
    const conf = await readConf(options);
    if (options.has('drain-dag')) await confirmAction('Drain DAG "' + producer.definition.dagId + '" while materializing the asset?', options.has('yes'));
    const { record } = await createAssetMaterializationDagRun(store, {
      dagId: producer.definition.dagId, triggeredBy: 'cli', logicalDate: date('logical-date'),
      runId: options.get('dag-run-id') ?? null, runAfter: date('run-after'),
      dataIntervalStart: date('data-interval-start'), dataIntervalEnd: date('data-interval-end'),
      partitionKey: options.get('partition-key') ?? null, conf, note: options.get('note') ?? null,
      bundleVersion: options.get('bundle-version') ?? null, drainDag: options.has('drain-dag'),
    });
    const run = record.dagRun;
    printRows([{ dag_id: run.dagId, dag_run_id: run.runId, run_type: run.runType, state: run.state,
      logical_date: run.logicalDate?.toISOString() ?? null, run_after: run.runAfter.toISOString(),
      partition_key: run.partitionKey ?? null, partition_date: run.partitionDate?.toISOString() ?? null }], runColumns, output as Output);
  } finally { await store.close(); }
}

function assetRow(asset: AssetRecord) {
  return { id: asset.assetId, name: asset.name ?? asset.uri, uri: asset.uri,
    created_at: asset.createdAt.toISOString(), updated_at: asset.updatedAt.toISOString() };
}

function parseAssetId(value: string): number {
  if (!/^[1-9]\d*$/u.test(value) || !Number.isSafeInteger(Number(value))) throw new Error('Asset ID must be a positive safe integer.');
  return Number(value);
}

async function selectAsset(store: MetadataStore, id: number | undefined, options: ReadonlyMap<string, string>): Promise<AssetRecord> {
  const name = options.get('name');
  const uri = options.get('uri');
  const asset = id !== undefined ? await store.getAssetRecord(id) : uri !== undefined ? await store.getAssetRecordByUri(uri)
    : name === undefined ? null : await store.getAssetRecordByName(name) ?? await store.getAssetRecordByUri(name);
  if (asset === null) throw new Error('Asset was not found.');
  return asset;
}

async function readConf(options: ReadonlyMap<string, string>): Promise<Readonly<Record<string, unknown>>> {
  let value: JsonValue;
  const file = options.get('conf-file');
  if (file !== undefined) value = await readAdminFile(file, ['json'], 'json');
  else {
    try { value = cloneJsonValue(JSON.parse(options.get('conf') ?? '{}') as unknown, 'DAG run configuration'); }
    catch { throw new Error('--conf must contain a JSON object.'); }
  }
  if (!isAdminObject(value)) throw new Error('DAG run configuration must be a JSON object.');
  return value;
}
