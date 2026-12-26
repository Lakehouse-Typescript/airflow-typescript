import { cliName } from './cli-name.js';
import { stderr } from 'node:process';
import { collectPages, commaList, confirmAction, dateOption, integerOption, matchRegularExpression, printRows, requireArguments, resolveDagRunIdentifier, validateColumns } from './cli-common.js';
import type { Output, Row } from './cli-common.js';
import { loadAirflowPluginsFromConfig } from './airflow-plugin.js';
import { getAirflowConfigBoolean } from './config.js';
import { serializeComponentJobs } from './component-jobs.js';
import { renderDagDependenciesDot, renderDagDot } from './dag-graph.js';
import { saveDagGraph } from './dag-graph-output.js';
import { reserializeDags } from './dag-reserialize.js';
import { clearDagRun, matchesDagRunClearState, selectDagRunsForClear } from './dag-run-clear-service.js';
import { createManualDagRun } from './manual-dag-run-service.js';
import { automatedRunInfo, nextScheduledRunInfo } from './schedule-preview.js';
import { createMetadataStore } from './storage/metadata-store.js';
import { deserializeTimetable, inferTimetableDefinition } from './timetable/serialization.js';
import { ContinuousTimetable } from './timetable/simple.js';
import { parseZonedDate } from './zoned-date.js';
import { validatePartitionKey } from './partition-key.js';
import type { DagRunClearSelector } from './dag-run-clear-service.js';
import type { DagDefinitionRecord, DagRunRecord, MetadataStore } from './storage/metadata-store.js';
import type { DagRunInfo } from './timetable/types.js';
import type { DagRunState, DagRunType } from './types.js';

const commands: Readonly<Record<string, { readonly values: readonly string[]; readonly flags: readonly string[]; readonly usage: string }>> = {
  list: {
    values: ['limit', 'offset', 'bundle-name', 'tags', 'owners', 'columns'],
    flags: ['paused', 'active', 'draining', 'include-stale'],
    usage: 'list [--paused | --active | --draining] [--bundle-name NAME] [--tags A,B] [--owners A,B] [--limit N] [--offset N] [--columns A,B] [--include-stale]',
  },
  details: { values: [], flags: [], usage: 'details DAG_ID' },
  show: { values: ['save'], flags: [], usage: 'show DAG_ID [--save FILE.dot|FILE.svg|FILE.png|FILE.pdf]' },
  'show-dependencies': { values: ['save', 'bundle-name'], flags: [], usage: 'show-dependencies [--bundle-name NAME] [--save FILE.dot|FILE.svg|FILE.png|FILE.pdf]' },
  delete: { values: [], flags: ['yes'], usage: 'delete DAG_ID [--yes]' },
  clear: {
    values: ['run-id', 'partition-key', 'partition-date-start', 'partition-date-end'],
    flags: ['only-failed', 'only-running', 'keep-task-state', 'dry-run', 'yes'],
    usage: 'clear DAG_ID (--run-id ID | --partition-key KEY | --partition-date-start DATE / --partition-date-end DATE) [--only-failed] [--only-running] [--keep-task-state] [--dry-run] [--yes]',
  },
  reserialize: {
    values: ['bundle-name', 'timeout'], flags: ['wait', 'dry-run'],
    usage: 'reserialize [--bundle-name A,B] [--dry-run | --wait] [--timeout SECONDS]',
  },
  'list-runs': {
    values: ['state', 'start-date', 'end-date', 'limit', 'offset'],
    flags: ['no-backfill'],
    usage: 'list-runs DAG_ID [--state STATE] [--start-date DATE] [--end-date DATE] [--no-backfill] [--limit N] [--offset N]',
  },
  state: { values: [], flags: [], usage: 'state DAG_ID RUN_ID_OR_LOGICAL_DATE' },
  trigger: {
    values: ['conf', 'logical-date', 'run-id', 'run-after', 'data-interval-start', 'data-interval-end', 'partition-key', 'bundle-version', 'note'],
    flags: ['no-replace-microseconds', 'drain-dag'],
    usage: 'trigger DAG_ID [--conf JSON] [--logical-date DATE] [--run-id ID] [--run-after DATE] [--data-interval-start DATE --data-interval-end DATE] [--partition-key KEY] [--bundle-version VERSION] [--note TEXT] [--drain-dag] [--no-replace-microseconds]',
  },
  pause: { values: [], flags: ['treat-dag-id-as-regex', 'yes'], usage: 'pause DAG_ID... [--treat-dag-id-as-regex] [--yes]' },
  unpause: { values: [], flags: ['treat-dag-id-as-regex', 'yes'], usage: 'unpause DAG_ID... [--treat-dag-id-as-regex] [--yes]' },
  'next-execution': {
    values: ['num-executions', 'field'],
    flags: ['table'],
    usage: 'next-execution DAG_ID [--num-executions N] [--field FIELD] [--table]',
  },
  'list-import-errors': {
    values: ['bundle-name', 'limit', 'offset'],
    flags: [],
    usage: 'list-import-errors [--bundle-name NAME] [--limit N] [--offset N]',
  },
  'list-jobs': {
    values: ['dag-id', 'state', 'job-type', 'limit', 'offset'],
    flags: [],
    usage: 'list-jobs [--dag-id ID] [--state STATE] [--job-type TYPE] [--limit N] [--offset N]',
  },
};

const aliases: Readonly<Record<string, string>> = {
  '-o': 'output', '-c': 'conf', '-l': 'logical-date', '-r': 'run-id',
  '-s': 'start-date', '-e': 'end-date', '-n': 'num-executions', '-y': 'yes', '-f': 'only-failed', '-B': 'bundle-name',
};

export async function runDagCli(arguments_: readonly string[]): Promise<void> {
  const [command, ...rest] = arguments_;
  if (command === undefined || command === '--help' || command === '-h') {
    printDagUsage();
    return;
  }
  if (!Object.hasOwn(commands, command)) throw new Error('Unknown dags command "' + command + '".');
  const specification = commands[command]!;
  if (rest.includes('--help') || rest.includes('-h')) {
    console.log(`Usage: ${cliName} dags ` + specification.usage + ' [--output table|json|yaml|plain] [--database URL] [--provider-config MODULE]');
    return;
  }
  const { options, positional } = parseDagOptions(rest, specification.values, specification.flags, command);
  const outputValue = options.get('output');
  if (outputValue !== undefined && !['table', 'json', 'yaml', 'plain'].includes(outputValue)) {
    throw new Error('--output must be table, json, yaml, or plain.');
  }
  const output = outputValue as Output | undefined;
  const limit = integerOption(options, 'limit');
  const offset = integerOption(options, 'offset') ?? 0;
  await loadAirflowPluginsFromConfig(options.get('provider-config'));
  const store = createMetadataStore(options.get('database'));
  try {
    await store.initialize();
    switch (command) {
      case 'list': {
        requireArguments(positional, 0, 0);
        const states = (['paused', 'active', 'draining'] as const).filter((state) => options.has(state));
        if (states.length > 1) throw new Error('Choose one of --paused, --active, or --draining.');
        const rows = await collectPages(limit, offset, async (pageLimit, pageOffset) => {
          const page = await store.listDagDefinitions({
            limit: pageLimit, offset: pageOffset, excludeStale: !options.has('include-stale'),
            ...(states[0] === undefined ? {} : { schedulingState: states[0] }),
            ...(options.has('bundle-name') ? { bundleName: options.get('bundle-name')! } : {}),
            ...(options.has('tags') ? { tags: commaList(options.get('tags')!, '--tags') } : {}),
            ...(options.has('owners') ? { owners: commaList(options.get('owners')!, '--owners') } : {}),
          });
          return { items: page.items.map(serializeDag), totalEntries: page.totalEntries };
        });
        const columns = options.has('columns') ? commaList(options.get('columns')!, '--columns')
          : output === 'json' || output === 'yaml' ? dagColumns : ['dag_id', 'fileloc', 'owners', 'is_paused'];
        validateColumns(columns, dagColumns);
        printRows(rows, columns, output ?? 'table');
        break;
      }
      case 'details': {
        requireArguments(positional, 1, 1);
        const dag = await requireDag(store, positional[0]!);
        const row = serializeDag(dag);
        const format = output ?? 'table';
        if (format === 'table') printRows(dagColumns.map((field) => ({ field, value: row[field] })), ['field', 'value'], format);
        else printRows([row], dagColumns, format);
        break;
      }
      case 'show': {
        requireArguments(positional, 1, 1);
        const dag = await requireDag(store, positional[0]!);
        const dot = renderDagDot(dag.definition);
        const filename = options.get('save');
        if (filename !== undefined) await saveDagGraph(dot, filename);
        if (output !== undefined) printRows([{ dag_id: dag.definition.dagId, dot }], ['dag_id', 'dot'], output);
        else if (filename === undefined) process.stdout.write(dot);
        break;
      }
      case 'show-dependencies': {
        requireArguments(positional, 0, 0);
        const bundleName = options.get('bundle-name');
        if (bundleName !== undefined && await store.getDagBundle(bundleName) === null) {
          throw new Error('DAG bundle "' + bundleName + '" was not found.');
        }
        const dags = await collectPages(undefined, 0, async (pageLimit, pageOffset) => {
          const page = await store.listDagDefinitions({
            limit: pageLimit, offset: pageOffset, excludeStale: true,
            ...(options.has('bundle-name') ? { bundleName: options.get('bundle-name')! } : {}),
          });
          return { items: page.items.map((dag) => dag.definition), totalEntries: page.totalEntries };
        });
        const { dot, unresolved } = renderDagDependenciesDot(dags);
        if (unresolved > 0) console.error(unresolved + ' dynamic DAG reference(s) could not be resolved.');
        const filename = options.get('save');
        if (filename !== undefined) await saveDagGraph(dot, filename);
        if (output !== undefined) printRows([{ dot, unresolved }], ['dot', 'unresolved'], output);
        else if (filename === undefined) process.stdout.write(dot);
        break;
      }
      case 'delete': {
        requireArguments(positional, 1, 1);
        const dagId = positional[0]!;
        await requireDag(store, dagId);
        await confirmAction('Delete all metadata for DAG "' + dagId + '"?', options.has('yes'));
        const result = await store.deleteDagDefinition(dagId);
        if (result === 'not_found') throw new Error('DAG "' + dagId + '" was not found.');
        if (result === 'conflict') throw new Error('DAG "' + dagId + '" has running task instances.');
        printRows([{ dag_id: dagId, deleted: true }], ['dag_id', 'deleted'], output ?? 'table');
        break;
      }
      case 'clear': {
        requireArguments(positional, 1, 1);
        const dag = await requireDag(store, positional[0]!);
        const runId = options.get('run-id');
        const partitionKey = options.get('partition-key');
        const startValue = options.get('partition-date-start');
        const endValue = options.get('partition-date-end');
        const modes = Number(runId !== undefined) + Number(partitionKey !== undefined) + Number(startValue !== undefined || endValue !== undefined);
        if (modes !== 1) throw new Error('Choose one of --run-id, --partition-key, or a partition date range.');
        let selector: DagRunClearSelector;
        if (runId !== undefined) {
          if (runId.length === 0) throw new Error('--run-id must not be empty.');
          selector = { runId };
        } else if (partitionKey !== undefined) {
          validatePartitionKey(partitionKey);
          selector = { partitionKey };
        } else {
          const timetable = dag.definition.timetableDefinition;
          const timezone = timetable !== null && 'timezone' in timetable ? timetable.timezone : dag.definition.timezone;
          selector = {
            ...(startValue === undefined ? {} : { partitionDateStart: parseZonedDate(startValue, timezone, '--partition-date-start') }),
            ...(endValue === undefined ? {} : { partitionDateEnd: parseZonedDate(endValue, timezone, '--partition-date-end') }),
          };
        }
        const runs = await selectDagRunsForClear(store, dag.definition.dagId, selector);
        const filters = { onlyFailed: options.has('only-failed'), onlyRunning: options.has('only-running') };
        const rows: Row[] = [];
        if (runs.length > 0 && !options.has('dry-run') && !options.has('yes')) {
          if (stderr.isTTY) for (const run of runs) console.error('  ' + run.dagRun.runId);
          await confirmAction('Clear ' + runs.length + ' DAG run(s) for "' + dag.definition.dagId + '"?', false);
        }
        const runOnLatestVersion = dag.definition.rerunWithLatestVersion ??
          getAirflowConfigBoolean('core', 'rerun_with_latest_version') ?? false;
        for (const run of runs) {
          if (options.has('dry-run')) {
            const instances = await store.listTaskInstances(run.dagRun.dagId, run.dagRun.runId);
            rows.push({ dag_id: run.dagRun.dagId, dag_run_id: run.dagRun.runId, state: 'preview',
              task_instances: instances.filter((instance) => matchesDagRunClearState(instance, filters)).length });
          } else {
            const result = await clearDagRun(store, dag, run, {
              ...filters, runOnLatestVersion, keepTaskState: options.has('keep-task-state'),
            });
            rows.push({ dag_id: run.dagRun.dagId, dag_run_id: run.dagRun.runId, state: result.state, task_instances: result.taskInstanceCount });
            if (result.state === 'conflict' || result.state === 'not_found') process.exitCode = 1;
          }
        }
        printRows(rows, ['dag_id', 'dag_run_id', 'state', 'task_instances'], output ?? 'table');
        break;
      }
      case 'reserialize': {
        requireArguments(positional, 0, 0);
        if (options.has('dry-run') && options.has('wait')) throw new Error('Choose either --dry-run or --wait.');
        if (options.has('timeout') && !options.has('wait')) throw new Error('--timeout requires --wait.');
        const results = await reserializeDags(store, {
          ...(options.has('bundle-name') ? { bundleNames: commaList(options.get('bundle-name')!, '--bundle-name') } : {}),
          dryRun: options.has('dry-run'),
          ...(options.has('wait') ? { waitSeconds: integerOption(options, 'timeout') ?? 60 } : {}),
        });
        const rows = results.map((result) => ({ bundle_name: result.bundleName, files: result.fileCount,
          state: result.state, import_errors: result.importErrors }));
        printRows(rows, ['bundle_name', 'files', 'state', 'import_errors'], output ?? 'table');
        if (results.some((result) => result.state === 'pending' || (result.importErrors ?? 0) > 0)) process.exitCode = 1;
        break;
      }
      case 'list-runs': {
        requireArguments(positional, 1, 1);
        const dagId = positional[0]!;
        await requireDag(store, dagId);
        const state = options.get('state');
        if (state !== undefined && !['queued', 'running', 'success', 'failed'].includes(state)) {
          throw new Error('--state must be queued, running, success, or failed.');
        }
        const start = dateOption(options, 'start-date');
        const end = dateOption(options, 'end-date');
        if (start !== null && end !== null && start > end) throw new Error('--end-date must be at or after --start-date.');
        const runTypes: readonly DagRunType[] = ['manual', 'operator_triggered', 'scheduled', 'asset_triggered', 'asset_materialization'];
        const rows = await collectPages(limit, offset, async (pageLimit, pageOffset) => {
          const page = await store.listDagRunBatchRecords({
            dagIds: [dagId], pageLimit, pageOffset, orderBy: '-run_after', orderByType: 'get',
            ...(state === undefined ? {} : { states: [state as DagRunState] }),
            ...(start === null ? {} : { logicalDateGte: start }),
            ...(end === null ? {} : { logicalDateLte: end }),
            ...(options.has('no-backfill') ? { runTypes } : {}),
          });
          return { items: page.items.map(serializeRun), totalEntries: page.totalEntries };
        });
        printRows(rows, runColumns, output ?? 'table');
        break;
      }
      case 'state': {
        requireArguments(positional, 2, 2);
        const [dagId, identifier] = positional as [string, string];
        await requireDag(store, dagId);
        const record = await resolveDagRunIdentifier(store, dagId, identifier);
        if (record === null) throw new Error('DAG run "' + identifier + '" was not found.');
        if (output === undefined || output === 'plain') console.log(record.dagRun.state);
        else printRows([{ dag_id: dagId, dag_run_id: record.dagRun.runId, state: record.dagRun.state }], ['dag_id', 'dag_run_id', 'state'], output);
        break;
      }
      case 'trigger': {
        requireArguments(positional, 1, 1);
        const logicalDate = dateOption(options, 'logical-date') ?? new Date();
        if (!options.has('no-replace-microseconds')) logicalDate.setUTCMilliseconds(0);
        let conf: unknown = {};
        if (options.has('conf')) {
          try { conf = JSON.parse(options.get('conf')!); }
          catch { throw new Error('--conf must contain a JSON object.'); }
          if (conf === null || typeof conf !== 'object' || Array.isArray(conf)) throw new Error('--conf must contain a JSON object.');
        }
        const result = await createManualDagRun(store, {
          dagId: positional[0]!, logicalDate,
          runId: options.get('run-id') ?? null,
          runAfter: dateOption(options, 'run-after'),
          dataIntervalStart: dateOption(options, 'data-interval-start'),
          dataIntervalEnd: dateOption(options, 'data-interval-end'),
          partitionKey: options.get('partition-key') ?? null, bundleVersion: options.get('bundle-version') ?? null,
          note: options.get('note') ?? null, drainDag: options.has('drain-dag'),
          conf: conf as Readonly<Record<string, unknown>>, triggeredBy: 'cli', triggeringUserName: process.env.USER ?? null,
        });
        printRows([serializeRun(result.record)], runColumns, output ?? 'table');
        break;
      }
      case 'pause':
      case 'unpause': {
        requireArguments(positional, 1, Number.MAX_SAFE_INTEGER);
        let dagIds = [...new Set(positional)];
        if (options.has('treat-dag-id-as-regex')) {
          if (dagIds.length !== 1) throw new Error('Provide one regular expression.');
          const dags = await collectPages(undefined, 0, async (pageLimit, pageOffset) => {
            const page = await store.listDagDefinitions({ limit: pageLimit, offset: pageOffset, excludeStale: true });
            return { items: page.items.map((dag) => dag.definition.dagId), totalEntries: page.totalEntries };
          });
          dagIds = await matchRegularExpression(dagIds[0]!, dags, 'DAG ID');
          if (dagIds.length === 0) throw new Error('No DAGs match the regular expression.');
        }
        if ((dagIds.length > 1 || options.has('treat-dag-id-as-regex')) && !options.has('yes')) {
          await confirmAction(command + ' ' + dagIds.length + ' DAG(s) (' + dagIds.join(', ') + ')?', false);
        }
        const state = command === 'pause' ? 'paused' : 'active';
        const result = await store.setDagSchedulingStates(dagIds.map((dagId) => ({ dagId, schedulingState: state })), 'fail');
        if (result.missingDagIds.length > 0) throw new Error('DAGs not found: ' + result.missingDagIds.join(', ') + '.');
        printRows(result.updatedDagIds.map((dagId) => ({ dag_id: dagId, scheduling_state: state })), ['dag_id', 'scheduling_state'], output ?? 'table');
        break;
      }
      case 'next-execution': {
        requireArguments(positional, 1, 1);
        const count = integerOption(options, 'num-executions') ?? 1;
        if (count < 1 || count > 10000) throw new Error('--num-executions must be from 1 through 10000.');
        const requestedField = options.get('field') ?? 'logical_date';
        const field = ({ data_interval_start: 'data_interval.start', data_interval_end: 'data_interval.end' } as Readonly<Record<string, string>>)[requestedField] ?? requestedField;
        const fields = ['logical_date', 'run_after', 'data_interval.start', 'data_interval.end', 'partition_key', 'partition_date'];
        if (!fields.includes(field)) throw new Error('--field must be one of ' + fields.join(', ') + '.');
        const dag = await requireDag(store, positional[0]!);
        const definition = dag.definition;
        const timetable = deserializeTimetable(definition.timetableDefinition ?? inferTimetableDefinition(
          definition.schedule, definition.scheduleDescription, definition.timezone,
        ), definition.assetScheduleDefinition);
        if (timetable === null) throw new Error('DAG "' + definition.dagId + '" has no time-based schedule.');
        const last = await store.getLastAutomatedDagRun(definition.dagId, timetable.partitioned === true, timetable);
        const now = new Date();
        let previous = last === null ? null : automatedRunInfo(last.dagRun, timetable);
        let next: DagRunInfo | null = dag.nextRunInfo ?? nextScheduledRunInfo(timetable, definition, previous, now);
        const rows: Row[] = [];
        for (let index = 0; index < count && next !== null; index++) {
          rows.push({
            logical_date: next.logicalDate?.toISOString() ?? null, run_after: next.runAfter.toISOString(),
            'data_interval.start': next.dataInterval?.start.toISOString() ?? null,
            'data_interval.end': next.dataInterval?.end.toISOString() ?? null,
            partition_key: next.partitionKey ?? null, partition_date: next.partitionDate?.toISOString() ?? null,
          });
          if (index + 1 === count) break;
          previous = next;
          next = nextScheduledRunInfo(timetable, definition, previous, now);
          if (next !== null && next.runAfter.getTime() <= previous.runAfter.getTime() &&
              (next.partitionKey ?? null) === (previous.partitionKey ?? null)) {
            if (timetable instanceof ContinuousTimetable) break;
            throw new Error('The timetable did not advance to a new execution.');
          }
        }
        if (output === undefined && !options.has('table')) {
          for (const row of rows) console.log(row[field] ?? '');
        } else printRows(rows, options.has('table') ? fields : [field], output ?? 'table');
        break;
      }
      case 'list-import-errors': {
        requireArguments(positional, 0, 0);
        const rows = await collectPages(limit, offset, async (pageLimit, pageOffset) => {
          const page = await store.listDagImportErrors({
            limit: pageLimit, offset: pageOffset,
            ...(options.has('bundle-name') ? { bundleName: options.get('bundle-name')! } : {}),
          });
          return {
            items: page.items.map((error) => ({
              import_error_id: error.id, timestamp: error.createdAt.toISOString(), filename: error.filename,
              bundle_name: error.bundleName, stack_trace: error.stackTrace,
            })),
            totalEntries: page.totalEntries,
          };
        });
        printRows(rows, ['import_error_id', 'timestamp', 'filename', 'bundle_name', 'stack_trace'], output ?? 'table');
        if (rows.length > 0) process.exitCode = 1;
        break;
      }
      case 'list-jobs': {
        requireArguments(positional, 0, 0);
        const state = options.get('state');
        if (state !== undefined && !['running', 'success', 'restarting', 'failed'].includes(state)) {
          throw new Error('--state must be running, success, restarting, or failed.');
        }
        const jobs = serializeComponentJobs(await store.listComponentJobs())
          .filter((job) => (!options.has('dag-id') || job.dag_id === options.get('dag-id')) &&
            (!options.has('state') || job.state === options.get('state')) &&
            (!options.has('job-type') || job.job_type === options.get('job-type')))
          .sort((left, right) => right.start_date.localeCompare(left.start_date) || left.id - right.id);
        const rows = jobs.slice(offset, limit === undefined ? undefined : offset + limit);
        printRows(rows, ['id', 'dag_id', 'state', 'job_type', 'start_date', 'end_date', 'latest_heartbeat', 'hostname'], output ?? 'table');
        break;
      }
    }
  } finally {
    await store.close();
  }
}

const dagColumns = [
  'dag_id', 'dag_display_name', 'description', 'fileloc', 'relative_fileloc', 'owners', 'tags', 'is_paused',
  'scheduling_state', 'is_stale', 'has_import_errors', 'schedule', 'timezone', 'start_date', 'end_date',
  'catchup', 'max_active_runs', 'max_active_tasks', 'bundle_name', 'bundle_version', 'version_number',
  'timetable_description', 'timetable_periodic', 'timetable_partitioned', 'last_parsed_time', 'team_name',
  'allowed_run_types', 'next_dagrun_logical_date', 'next_dagrun_data_interval_start', 'next_dagrun_data_interval_end',
  'next_dagrun_run_after', 'next_dagrun_partition_key', 'next_dagrun_partition_date',
];

const runColumns = [
  'dag_id', 'dag_run_id', 'state', 'run_type', 'logical_date', 'run_after', 'data_interval_start',
  'data_interval_end', 'start_date', 'end_date', 'partition_key', 'partition_date', 'conf',
];

function serializeDag(record: DagDefinitionRecord): Row {
  const dag = record.definition;
  return {
    dag_id: dag.dagId, dag_display_name: dag.dagDisplayName ?? dag.dagId, description: dag.description,
    fileloc: record.sourceFile, relative_fileloc: record.relativeFileloc, owners: dag.owners ?? [], tags: dag.tags,
    is_paused: record.schedulingState === 'paused', scheduling_state: record.schedulingState,
    is_stale: record.isStale, has_import_errors: record.hasImportErrors, schedule: dag.schedule,
    timezone: dag.timezone, start_date: dag.startDate, end_date: dag.endDate, catchup: dag.catchup,
    max_active_runs: dag.maxActiveRuns, max_active_tasks: dag.maxActiveTasks,
    bundle_name: record.bundleName, bundle_version: record.bundleVersion, version_number: record.versionNumber,
    timetable_description: dag.scheduleDescription, timetable_periodic: dag.timetablePeriodic,
    timetable_partitioned: dag.timetablePartitioned ?? (dag.timetableDefinition?.type === 'cron_partition' ||
      dag.timetableDefinition?.type === 'partitioned_asset'),
    last_parsed_time: record.updatedAt.toISOString(), team_name: record.teamName,
    allowed_run_types: dag.allowedRunTypes ?? null,
    next_dagrun_logical_date: record.nextRunInfo?.logicalDate?.toISOString() ?? null,
    next_dagrun_data_interval_start: record.nextRunInfo?.dataInterval?.start.toISOString() ?? null,
    next_dagrun_data_interval_end: record.nextRunInfo?.dataInterval?.end.toISOString() ?? null,
    next_dagrun_run_after: record.nextRunInfo?.runAfter.toISOString() ?? null,
    next_dagrun_partition_key: record.nextRunInfo?.partitionKey ?? null,
    next_dagrun_partition_date: record.nextRunInfo?.partitionDate?.toISOString() ?? null,
  };
}

function serializeRun(record: DagRunRecord): Row {
  const run = record.dagRun;
  return {
    dag_id: run.dagId, dag_run_id: run.runId, state: run.state, run_type: run.runType,
    logical_date: run.logicalDate?.toISOString() ?? null, run_after: run.runAfter.toISOString(),
    data_interval_start: run.dataIntervalStart?.toISOString() ?? null,
    data_interval_end: run.dataIntervalEnd?.toISOString() ?? null,
    start_date: run.startDate?.toISOString() ?? null, end_date: run.endDate?.toISOString() ?? null,
    partition_key: run.partitionKey, partition_date: run.partitionDate?.toISOString() ?? null, conf: record.conf,
  };
}

async function requireDag(store: MetadataStore, dagId: string): Promise<DagDefinitionRecord> {
  const dag = await store.getDagDefinitionRecord(dagId);
  if (dag === null) throw new Error('DAG "' + dagId + '" was not found.');
  return dag;
}

function parseDagOptions(
  arguments_: readonly string[], values: readonly string[], flags: readonly string[], command: string,
): { readonly options: Map<string, string>; readonly positional: string[] } {
  const options = new Map<string, string>();
  const positional: string[] = [];
  const allowedValues = new Set([...values, 'output', 'database', 'provider-config']);
  const allowedFlags = new Set(flags);
  for (let index = 0; index < arguments_.length; index++) {
    const argument = arguments_[index]!;
    if (argument === '--') { positional.push(...arguments_.slice(index + 1)); break; }
    if (!argument.startsWith('-')) { positional.push(argument); continue; }
    const separator = argument.indexOf('=');
    const name = separator < 0 ? argument : argument.slice(0, separator);
    const key = command === 'clear' && name === '-r' ? 'only-running' : aliases[name] ?? (name.startsWith('--') ? name.slice(2) : '');
    if ((!allowedValues.has(key) && !allowedFlags.has(key)) || options.has(key)) {
      throw new Error('Unknown or repeated option "' + name + '".');
    }
    if (allowedFlags.has(key)) {
      if (separator >= 0) throw new Error('Option "' + name + '" does not take a value.');
      options.set(key, 'true');
    } else {
      const value = separator < 0 ? arguments_[++index] : argument.slice(separator + 1);
      if (value === undefined || value.startsWith('--')) throw new Error('Option "' + name + '" requires a value.');
      options.set(key, value);
    }
  }
  return { options, positional };
}

function printDagUsage(): void {
  console.log(`Usage: ${cliName} dags <command> [options]`);
  for (const specification of Object.values(commands)) console.log(`  ${cliName} dags ` + specification.usage);
  console.log('All commands accept --database URL, --provider-config MODULE, and --output table|json|yaml|plain.');
}
