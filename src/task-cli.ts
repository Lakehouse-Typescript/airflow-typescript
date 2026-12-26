import { cliName } from './cli-name.js';
import { inspect } from 'node:util';
import { stderr } from 'node:process';
import { loadAirflowPluginsFromConfig } from './airflow-plugin.js';
import { parseAirflowDate } from './airflow-date.js';
import { confirmAction, integerOption, printRows, requireArguments, resolveDagRunIdentifier } from './cli-common.js';
import { getDagRunDefinitionVersionId } from './dag-run-types.js';
import { isDefaultTaskPool } from './team-ownership.js';
import { getTaskInstanceDependencies } from './task-dependencies.js';
import { clearTaskInstanceKey } from './task-clear-selection.js';
import { applyTaskCliClear, planTaskCliClear, previewTaskCliClear } from './task-cli-clear.js';
import type { TaskClearOptions } from './task-cli-clear.js';
import { renderTaskInstanceFields } from './task-render-service.js';
import { createMetadataStore } from './storage/metadata-store.js';
import { deserializeTimetable, inferTimetableDefinition } from './timetable/serialization.js';
import type { Output } from './cli-common.js';
import type { DagDefinitionRecord, DagRunRecord, MetadataStore } from './storage/metadata-store.js';
import type { DagRun, TaskInstance } from './types.js';

const commands: Readonly<Record<string, { readonly values: readonly string[]; readonly flags: readonly string[]; readonly usage: string }>> = {
  list: { values: ['bundle-name'], flags: [], usage: 'list DAG_ID [--bundle-name NAME]' },
  state: { values: ['bundle-name', 'map-index', 'region-id', 'region-index'], flags: [],
    usage: 'state DAG_ID TASK_ID RUN_ID_OR_LOGICAL_DATE [--map-index N] [--region-id ID --region-index N]' },
  'states-for-dag-run': { values: ['bundle-name'], flags: [], usage: 'states-for-dag-run DAG_ID RUN_ID_OR_LOGICAL_DATE' },
  'failed-deps': { values: ['bundle-name', 'map-index', 'region-id', 'region-index'], flags: [],
    usage: 'failed-deps DAG_ID TASK_ID RUN_ID_OR_LOGICAL_DATE [--map-index N] [--region-id ID --region-index N]' },
  render: { values: ['bundle-name', 'map-index', 'region-id', 'region-index', 'bundle-cache-dir'], flags: [],
    usage: 'render DAG_ID TASK_ID RUN_ID_OR_LOGICAL_DATE [--map-index N] [--region-id ID --region-index N] [--bundle-cache-dir PATH]' },
  clear: { values: ['bundle-name', 'task-regex', 'start-date', 'end-date'],
    flags: ['dag-regex', 'upstream', 'downstream', 'only-failed', 'only-running', 'keep-task-state', 'dry-run', 'yes'],
    usage: 'clear DAG_ID [--dag-regex] [--task-regex REGEX] [--start-date DATE] [--end-date DATE] [--upstream] [--downstream] [--only-failed | --only-running] [--keep-task-state] [--dry-run] [--yes]' },
};

const aliases: Readonly<Record<string, string>> = {
  '-B': 'bundle-name', '-o': 'output', '-v': 'verbose', '-R': 'dag-regex', '-u': 'upstream', '-d': 'downstream',
  '-f': 'only-failed', '-r': 'only-running', '-s': 'start-date', '-e': 'end-date', '-t': 'task-regex', '-y': 'yes',
};

export async function runTaskCli(arguments_: readonly string[]): Promise<void> {
  const [command, ...rest] = arguments_;
  if (command === undefined || command === '--help' || command === '-h') {
    console.log(`Usage: ${cliName} tasks <command> [options]`);
    for (const specification of Object.values(commands)) console.log(`  ${cliName} tasks ` + specification.usage);
    console.log('All commands accept --database URL, --provider-config MODULE, --bundle-name NAME, and --output table|json|yaml|plain.');
    return;
  }
  if (!Object.hasOwn(commands, command)) throw new Error('Unknown tasks command "' + command + '".');
  const specification = commands[command]!;
  if (rest.includes('--help') || rest.includes('-h')) {
    console.log(`Usage: ${cliName} tasks ` + specification.usage + ' [--bundle-name NAME] [--output table|json|yaml|plain] [--database URL] [--provider-config MODULE]');
    return;
  }
  const { options, positional, bundleNames } = parseTaskOptions(rest, specification.values, specification.flags);
  const outputValue = options.get('output');
  if (outputValue !== undefined && !['table', 'json', 'yaml', 'plain'].includes(outputValue)) {
    throw new Error('--output must be table, json, yaml, or plain.');
  }
  const output = outputValue as Output | undefined;
  await loadAirflowPluginsFromConfig(options.get('provider-config'));
  const store = createMetadataStore(options.get('database'));
  try {
    await store.initialize();
    if (options.has('verbose')) console.error('Reading task metadata.');
    if (command === 'clear') {
      requireArguments(positional, 1, 1);
      const clearOptions: TaskClearOptions = {
        dag: positional[0]!, dagRegex: options.has('dag-regex'), bundleNames,
        ...(options.has('task-regex') ? { taskRegex: options.get('task-regex')! } : {}),
        ...(options.has('start-date') ? { startDate: options.get('start-date')! } : {}),
        ...(options.has('end-date') ? { endDate: options.get('end-date')! } : {}),
        onlyFailed: options.has('only-failed'), onlyRunning: options.has('only-running'),
        upstream: options.has('upstream'), downstream: options.has('downstream'),
      };
      const selections = await planTaskCliClear(store, clearOptions);
      const preview = await previewTaskCliClear(store, selections, clearOptions);
      const rows = preview.map(({ instance, action, forksLoop }) => ({ ...serializeInstance(instance, null), action, forks_loop: forksLoop }));
      const columns = ['dag_id', 'dag_run_id', 'task_id', 'map_index', 'region_id', 'region_index', 'state', 'action', 'forks_loop'];
      if (options.has('dry-run')) { printRows(rows, columns, output ?? 'table'); return; }
      if (selections.length === 0) { printRows([], columns, output ?? 'table'); return; }
      if (!options.has('yes')) {
        if (stderr.isTTY) for (const row of rows.slice(0, 20)) {
          console.error('  ' + row.action + ' ' + row.dag_id + '/' + row.dag_run_id + '/' + row.task_id + '[' + row.map_index + ']');
        }
        const superseded = preview.filter((entry) => entry.action === 'supersede').length;
        await confirmAction('Clear ' + selections.length + ' task instance(s)' + (superseded === 0 ? '' : ' and supersede ' + superseded + ' later iteration(s)') + '?', false);
      }
      const result = await applyTaskCliClear(store, selections, clearOptions, options.has('keep-task-state'));
      if (result.state !== 'cleared') throw new Error('The selected task instances changed before they could be cleared.');
      const forkKeys = new Set(preview.filter((entry) => entry.forksLoop).map(({ instance }) => clearTaskInstanceKey(instance)));
      printRows(result.taskInstances.map((instance) => ({ ...serializeInstance(instance, null), action: 'cleared',
        forks_loop: forkKeys.has(clearTaskInstanceKey(instance)) })), columns, output ?? 'table');
      return;
    }
    requireArguments(positional, command === 'list' ? 1 : command === 'states-for-dag-run' ? 2 : 3,
      command === 'list' ? 1 : command === 'states-for-dag-run' ? 2 : 3);
    const dag = await requireDag(store, positional[0]!);
    if (bundleNames.length > 0 && (dag.bundleName === null || !bundleNames.includes(dag.bundleName))) {
      throw new Error('The DAG does not belong to the selected bundle.');
    }
    if (command === 'list') {
      const rows = [...dag.definition.tasks].sort((left, right) => left.taskId.localeCompare(right.taskId))
        .map((task) => ({ task_id: task.taskId }));
      printRows(rows, ['task_id'], output ?? 'plain');
      return;
    }
    const identifier = positional[command === 'states-for-dag-run' ? 1 : 2]!;
    let run = await resolveDagRunIdentifier(store, dag.definition.dagId, identifier);
    const persisted = run !== null;
    if (run === null) {
      if (command !== 'render') throw new Error('DAG run "' + identifier + '" was not found.');
      run = createRenderRun(dag, identifier);
    }
    if (bundleNames.length > 0 && run.dagRun.bundleName != null && !bundleNames.includes(run.dagRun.bundleName)) {
      throw new Error('The DAG run does not belong to the selected bundle.');
    }
    if (command === 'states-for-dag-run') {
      const instances = await store.listTaskInstances(dag.definition.dagId, run.dagRun.runId);
      const mapped = instances.some((instance) => instance.mapIndex >= 0);
      const looped = instances.some((instance) => instance.regionId != null);
      const columns = ['dag_id', 'logical_date', 'task_id', 'state', 'start_date', 'end_date',
        ...(mapped ? ['map_index'] : []), ...(looped ? ['region_id', 'region_index'] : [])];
      printRows(instances.map((instance) => serializeInstance(instance, run!.dagRun.logicalDate)), columns, output ?? 'table');
      return;
    }
    const taskId = positional[1]!;
    const mapIndex = parseMapIndex(options.get('map-index'));
    const regionId = options.get('region-id');
    const regionIndex = integerOption(options, 'region-index');
    if ((regionId === undefined) !== (regionIndex === undefined) || regionIndex === 0 || regionId === '') {
      throw new Error('--region-id and a positive --region-index must be provided together.');
    }
    const instances = persisted ? await store.listTaskInstances(dag.definition.dagId, run.dagRun.runId) : [];
    const matching = instances.filter((instance) => instance.taskId === taskId && instance.mapIndex === mapIndex &&
      (regionId === undefined || (instance.regionId === regionId && instance.regionIndex === regionIndex)));
    if (matching.length > 1) throw new Error('Multiple loop regions match. Select --region-id and --region-index.');
    let instance = matching[0];
    if (instance === undefined && command === 'render' && regionId === undefined) {
      const versionId = run.dagRun.bundleVersioningDisabled ? null : getDagRunDefinitionVersionId(run.dagRun);
      const definition = versionId === null ? dag.definition : (await store.getDagVersionById(dag.definition.dagId, versionId))?.versionData;
      if (definition === undefined) throw new Error('The DAG run version is unavailable.');
      const task = definition.tasks.find((candidate) => candidate.taskId === taskId);
      if (task !== undefined && task.loopGroupId == null) {
        instance = {
          dagId: dag.definition.dagId, runId: run.dagRun.runId, taskId, mapIndex, state: 'none', tryNumber: 0,
          maxTries: task.retries + 1, queue: task.queue ?? 'default',
          pool: isDefaultTaskPool(task) ? await store.getDefaultTaskPoolForDag(dag.definition.dagId) : task.pool,
          poolSlots: task.poolSlots,
          startDate: null, endDate: null, durationMs: null, result: null, error: null,
        };
      }
    }
    if (instance === undefined) throw new Error('Task instance "' + taskId + '" at map index ' + mapIndex + ' was not found.');
    if (command === 'state') {
      if (output === undefined) console.log(instance.state);
      else printRows([serializeInstance(instance, run.dagRun.logicalDate)], ['dag_id', 'dag_run_id', 'task_id', 'map_index', 'state'], output);
    } else if (command === 'failed-deps') {
      const dependencies = await getTaskInstanceDependencies(store, dag, run, instance);
      if (output !== undefined) printRows(dependencies.map((dependency) => ({ name: dependency.name, reason: dependency.reason })), ['name', 'reason'], output);
      else if (instance.state !== 'none' && instance.state !== 'scheduled') console.log('Task instance is in state ' + instance.state + '.');
      else if (dependencies.length === 0) console.log('Task instance dependencies are all met.');
      else {
        console.log('Task instance dependencies not met:');
        for (const dependency of dependencies) console.log(dependency.name + ': ' + dependency.reason);
      }
    } else if (command === 'render') {
      const fields = await renderTaskInstanceFields(store, dag, run, instance, options.get('bundle-cache-dir'), persisted);
      if (output !== undefined) printRows([fields], Object.keys(fields), output);
      else for (const [field, value] of Object.entries(fields)) {
        console.log('--- ' + field + ' ---');
        console.log(typeof value === 'string' ? value : inspect(value, { depth: null, colors: false }));
      }
    }
  } finally { await store.close(); }
}

async function requireDag(store: MetadataStore, dagId: string): Promise<DagDefinitionRecord> {
  const dag = await store.getDagDefinitionRecord(dagId);
  if (dag === null) throw new Error('DAG "' + dagId + '" was not found.');
  return dag;
}

function parseMapIndex(value: string | undefined): number {
  if (value === undefined) return -1;
  if (!/^(?:-1|\d+)$/u.test(value) || !Number.isSafeInteger(Number(value))) {
    throw new Error('--map-index must be a safe integer greater than or equal to -1.');
  }
  return Number(value);
}

function serializeInstance(instance: TaskInstance, logicalDate: Date | null) {
  return {
    dag_id: instance.dagId, dag_run_id: instance.runId, logical_date: logicalDate?.toISOString() ?? null,
    task_id: instance.taskId, map_index: instance.mapIndex < 0 ? null : instance.mapIndex,
    region_id: instance.regionId ?? null, region_index: instance.regionIndex ?? null, state: instance.state,
    start_date: instance.startDate?.toISOString() ?? null, end_date: instance.endDate?.toISOString() ?? null,
  };
}

function createRenderRun(dag: DagDefinitionRecord, identifier: string): DagRunRecord {
  let date: Date;
  try { date = parseAirflowDate(identifier, 'RUN_ID_OR_LOGICAL_DATE'); }
  catch { throw new Error('DAG run "' + identifier + '" was not found. Provide an existing run ID or an ISO logical date.'); }
  const definition = dag.definition;
  const timetable = deserializeTimetable(definition.timetableDefinition ?? inferTimetableDefinition(
    definition.schedule, definition.scheduleDescription, definition.timezone,
  ), definition.assetScheduleDefinition);
  const interval = timetable?.inferManualDataInterval?.(date) ?? { start: date, end: date };
  const run: DagRun = {
    dagId: definition.dagId, runId: identifier, runType: 'manual', state: 'running', queuedAt: date,
    logicalDate: date, partitionKey: null, partitionDate: null, dataIntervalStart: interval.start,
    dataIntervalEnd: interval.end, runAfter: interval.end, startDate: null, endDate: null,
    bundleName: dag.bundleName, bundleVersion: dag.bundleVersion,
  };
  return { id: 0, dagRun: run, conf: {}, note: null, backfillId: null };
}

function parseTaskOptions(arguments_: readonly string[], values: readonly string[], flags: readonly string[]) {
  const options = new Map<string, string>();
  const positional: string[] = [];
  const bundleNames: string[] = [];
  const allowedValues = new Set([...values, 'output', 'database', 'provider-config']);
  const allowedFlags = new Set([...flags, 'verbose']);
  for (let index = 0; index < arguments_.length; index++) {
    const argument = arguments_[index]!;
    if (argument === '--') { positional.push(...arguments_.slice(index + 1)); break; }
    if (!argument.startsWith('-')) { positional.push(argument); continue; }
    const separator = argument.indexOf('=');
    const name = separator < 0 ? argument : argument.slice(0, separator);
    const key = aliases[name] ?? (name.startsWith('--') ? name.slice(2) : '');
    if ((!allowedValues.has(key) && !allowedFlags.has(key)) || (key !== 'bundle-name' && options.has(key))) {
      throw new Error('Unknown or repeated option "' + name + '".');
    }
    if (allowedFlags.has(key)) {
      if (separator >= 0) throw new Error('Option "' + name + '" does not take a value.');
      options.set(key, 'true');
    } else {
      const value = separator < 0 ? arguments_[++index] : argument.slice(separator + 1);
      if (value === undefined || value.length === 0 || value.startsWith('--')) throw new Error('Option "' + name + '" requires a value.');
      if (key === 'bundle-name') bundleNames.push(value);
      else options.set(key, value);
    }
  }
  return { options, positional, bundleNames };
}
