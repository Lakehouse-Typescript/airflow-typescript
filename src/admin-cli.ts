import { cliName } from './cli-name.js';
import { loadAirflowPluginsFromConfig } from './airflow-plugin.js';
import { getConfiguredDagBundles } from './dag-bundle-config.js';
import { getAirflowConfigBoolean } from './config.js';
import { defaultTeamPoolName } from './team-ownership.js';
import { isAdminObject, readAdminFile, writeAdminJson } from './admin-cli-files.js';
import { collectPages, confirmAction, printRows, requireArguments } from './cli-common.js';
import { createMetadataStore } from './storage/metadata-store.js';
import { getVariableFromEnvironment } from './task-client.js';
import { cloneJsonValue } from './triggers.js';
import { redactVariableValue } from './variable-redaction.js';
import type { Output } from './cli-common.js';
import type { MetadataStore, PoolConfiguration, PoolRecord, VariableRecord } from './storage/metadata-store.js';
import type { JsonValue } from './triggers.js';

export interface CommandSpec {
  readonly usage: string;
  readonly minimum: number;
  readonly maximum: number;
  readonly values?: readonly string[];
  readonly flags?: readonly string[];
}

const poolCommands: Readonly<Record<string, CommandSpec>> = {
  list: { usage: 'list [--output table|json|yaml|plain]', minimum: 0, maximum: 0, values: ['output'] },
  get: { usage: 'get NAME [--output table|json|yaml|plain]', minimum: 1, maximum: 1, values: ['output'] },
  set: { usage: 'set NAME SLOTS DESCRIPTION [--include-deferred] [--team-name NAME]', minimum: 3, maximum: 3, flags: ['include-deferred'], values: ['team-name'] },
  delete: { usage: 'delete NAME [--yes]', minimum: 1, maximum: 1, flags: ['yes'] },
  import: { usage: 'import FILE', minimum: 1, maximum: 1 },
  export: { usage: 'export FILE', minimum: 1, maximum: 1 },
};

const variableCommands: Readonly<Record<string, CommandSpec>> = {
  list: { usage: 'list [--show-values] [--hide-sensitive] [--output table|json|yaml|plain]', minimum: 0, maximum: 0,
    values: ['output'], flags: ['show-values', 'hide-sensitive'] },
  get: { usage: 'get KEY [--team-name NAME] [--default VALUE] [--json]', minimum: 1, maximum: 1,
    values: ['default', 'team-name'], flags: ['json'] },
  set: { usage: 'set KEY VALUE [--description TEXT] [--team-name NAME | --global] [--json]', minimum: 2, maximum: 2,
    values: ['description', 'team-name'], flags: ['json', 'global'] },
  delete: { usage: 'delete KEY [--yes]', minimum: 1, maximum: 1, flags: ['yes'] },
  import: { usage: 'import FILE [--action-on-existing-key overwrite|fail|skip]', minimum: 1, maximum: 1,
    values: ['action-on-existing-key'] },
  export: { usage: 'export FILE --include-secrets', minimum: 1, maximum: 1, flags: ['include-secrets'] },
};

const teamCommands: Readonly<Record<string, CommandSpec>> = {
  list: { usage: 'list [--output table|json|yaml|plain]', minimum: 0, maximum: 0, values: ['output'] },
  create: { usage: 'create NAME', minimum: 1, maximum: 1 },
  delete: { usage: 'delete NAME [--yes]', minimum: 1, maximum: 1, flags: ['yes'] },
  sync: { usage: 'sync', minimum: 0, maximum: 0 },
  verify: { usage: 'verify', minimum: 0, maximum: 0 },
  'assign-bundle': { usage: 'assign-bundle BUNDLE TEAM', minimum: 2, maximum: 2 },
  'unassign-bundle': { usage: 'unassign-bundle BUNDLE', minimum: 1, maximum: 1 },
};

const aliases: Readonly<Record<string, string>> = {
  '-o': 'output', '-v': 'verbose', '-y': 'yes', '-j': 'json', '-d': 'default', '-a': 'action-on-existing-key',
};

export async function runAdminCli(kind: 'pools' | 'variables' | 'teams', arguments_: readonly string[]): Promise<void> {
  const commands = kind === 'pools' ? poolCommands : kind === 'teams' ? teamCommands : variableCommands;
  const [command, ...rest] = arguments_;
  if (command === undefined || command === '--help' || command === '-h') {
    console.log(`Usage: ${cliName} ` + kind + ' <command> [options]');
    for (const spec of Object.values(commands)) console.log(`  ${cliName} ` + kind + ' ' + spec.usage);
    console.log('All commands accept --database URL and --provider-config MODULE.');
    return;
  }
  if (!Object.hasOwn(commands, command)) throw new Error('Unknown ' + kind + ' command "' + command + '".');
  const spec = commands[command]!;
  if (rest.includes('--help') || rest.includes('-h')) {
    console.log(`Usage: ${cliName} ` + kind + ' ' + spec.usage + ' [--database URL] [--provider-config MODULE]');
    return;
  }
  const { options, positional } = parseAdminOptions(rest, spec);
  requireArguments(positional, spec.minimum, spec.maximum);
  const output = options.get('output') ?? 'table';
  if (!['table', 'json', 'yaml', 'plain'].includes(output)) throw new Error('--output must be table, json, yaml, or plain.');
  if (options.has('hide-sensitive') && !options.has('show-values')) {
    throw new Error('--hide-sensitive requires --show-values.');
  }
  if (kind === 'variables' && command === 'export' && !options.has('include-secrets')) {
    throw new Error('Variable exports contain values. Add --include-secrets to export them.');
  }
  await loadAirflowPluginsFromConfig(options.get('provider-config'));
  const store = createMetadataStore(options.get('database'));
  try {
    await store.initialize();
    if (options.has('verbose')) console.error('Reading ' + kind + ' metadata.');
    if (kind === 'pools') await runPools(store, command, positional, options, output as Output);
    else if (kind === 'teams') await runTeams(store, command, positional, options, output as Output);
    else await runVariables(store, command, positional, options, output as Output);
  } finally { await store.close(); }
}

async function runTeams(
  store: MetadataStore, command: string, args: readonly string[], options: ReadonlyMap<string, string>, output: Output,
): Promise<void> {
  const name = args[0]!;
  if (command === 'list') {
    printRows((await store.listTeams()).map((team) => ({ name: team })), ['name'], output);
  } else if (command === 'create') {
    if (!await store.createTeam(name)) throw new Error('Team "' + name + '" already exists.');
    console.log('Team "' + name + '" created.');
  } else if (command === 'delete') {
    await confirmAction('Delete team "' + name + '"?', options.has('yes'));
    if (!await store.deleteTeam(name)) throw new Error('Team "' + name + '" was not found.');
    console.log('Team "' + name + '" deleted.');
  } else if (command === 'sync' || command === 'verify') {
    const configured = [...new Set((getConfiguredDagBundles() ?? []).flatMap((bundle) =>
      bundle.teamName === undefined ? [] : [bundle.teamName],
    ))];
    if (command === 'sync') {
      const results = await store.syncTeams(configured);
      if (results.length === 0) console.log('No teams are configured in DAG bundles.');
      for (const result of results) {
        console.log('Team "' + result.name + '" ' + (result.teamCreated ? 'created' : 'ready') +
          (result.poolCreated ? ' and default pool created.' : '.'));
      }
      return;
    }
    const existing = new Set(await store.listTeams());
    const problems: string[] = [];
    if (configured.length > 0 && getAirflowConfigBoolean('core', 'multi_team') !== true) {
      problems.push('Configured teams require core.multi_team to be enabled.');
    }
    for (const team of configured) {
      if (!existing.has(team)) problems.push('Configured team "' + team + '" is missing.');
    }
    for (const team of existing) {
      const poolName = defaultTeamPoolName(team);
      const pool = await store.getPool(poolName);
      if (pool === null || pool.teamName !== team) {
        problems.push('Team "' + team + '" needs its own default pool "' + poolName + '".');
      }
    }
    if (problems.length > 0) {
      for (const problem of problems) console.error(problem);
      process.exitCode = 1;
    } else console.log('Team configuration is valid.');
  } else {
    const team = command === 'assign-bundle' ? args[1]! : null;
    if (!await store.setDagBundleTeam(name, team)) throw new Error('DAG bundle "' + name + '" was not found.');
    console.log('DAG bundle "' + name + '" updated.');
  }
}

async function runPools(
  store: MetadataStore, command: string, args: readonly string[], options: ReadonlyMap<string, string>, output: Output,
): Promise<void> {
  const name = args[0]!;
  const columns = ['pool', 'slots', 'description', 'include_deferred', 'occupied_slots', 'running_slots',
    'queued_slots', 'scheduled_slots', 'deferred_slots', 'open_slots', 'team_name'];
  if (command === 'list') {
    const pools = await collectPages(undefined, 0, (limit, offset) => store.listPools({ limit, offset }));
    printRows(pools.map(poolRow), columns, output);
  } else if (command === 'get') {
    const pool = await store.getPoolRecord(name);
    if (pool === null) throw new Error('Pool "' + name + '" was not found.');
    printRows([poolRow(pool)], columns, output);
  } else if (command === 'set') {
    const slots = parseSlots(args[1]!);
    await savePool(store, {
      poolName: name, slots, description: args[2]!, includeDeferred: options.has('include-deferred'),
      ...(options.has('team-name') ? { teamName: options.get('team-name')! } : {}),
    });
    console.log('Pool "' + name + '" saved.');
  } else if (command === 'delete') {
    if (await store.getPool(name) === null) throw new Error('Pool "' + name + '" was not found.');
    await confirmAction('Delete pool "' + name + '"?', options.has('yes'));
    if (!await store.deletePool(name)) throw new Error('The pool is in use or was already deleted.');
    console.log('Pool "' + name + '" deleted.');
  } else if (command === 'import') {
    const data = await readAdminFile(name, ['json']);
    if (!isAdminObject(data)) throw new Error('Pool imports must be a JSON object.');
    const pools = Object.entries(data).map(([poolName, value]) => parsePool(poolName, value));
    for (const pool of pools) await savePool(store, pool);
    console.log('Imported ' + pools.length + ' pool(s).');
  } else if (command === 'export') {
    const pools = await collectPages(undefined, 0, (limit, offset) => store.listPools({ limit, offset }));
    const data = Object.fromEntries(pools.map((pool) => [pool.poolName, {
      slots: pool.slots, description: pool.description, include_deferred: pool.includeDeferred, team_name: pool.teamName ?? null,
    }]));
    await writeAdminJson(name, data);
  }
}

async function runVariables(
  store: MetadataStore, command: string, args: readonly string[], options: ReadonlyMap<string, string>, output: Output,
): Promise<void> {
  const key = args[0]!;
  if (command === 'list') {
    const variables = await collectPages(undefined, 0, (limit, offset) => store.listVariables({ limit, offset }));
    const show = options.has('show-values');
    printRows(variables.map((variable) => show
      ? { key: variable.key, value: options.has('hide-sensitive') ? redactVariableValue(variable.key, variable.value, true) : variable.value,
          team_name: variable.teamName }
      : { key: variable.key, team_name: variable.teamName }), show ? ['key', 'value', 'team_name'] : ['key', 'team_name'], output);
  } else if (command === 'get') {
    const teamName = options.get('team-name') ?? null;
    const environmentValue = getVariableFromEnvironment(key, process.env, teamName);
    const stored = environmentValue === undefined ? await store.getVariable(key) : null;
    const value = environmentValue ?? (teamName === null ? stored?.value : await store.getTaskVariable(key, teamName) ?? undefined) ?? options.get('default');
    if (value === undefined) throw new Error('Variable "' + key + '" was not found.');
    if (options.has('json') && environmentValue === undefined && stored === null) {
      console.log(value);
    } else if (options.has('json')) console.log(JSON.stringify(parseJsonInput(value), null, 2));
    else console.log(value);
  } else if (command === 'set') {
    if (options.has('team-name') && options.has('global')) throw new Error('Choose --team-name or --global.');
    const input = args[1]!;
    const value = options.has('json') ? JSON.stringify(parseJsonInput(input)) : input;
    await store.setVariable(key, value, options.get('description'), new Date(),
      options.has('global') ? null : options.get('team-name'));
    console.log('Variable "' + key + '" saved.');
  } else if (command === 'delete') {
    if (await store.getVariable(key) === null) throw new Error('Variable "' + key + '" was not found.');
    await confirmAction('Delete variable "' + key + '"?', options.has('yes'));
    if (!await store.deleteVariable(key)) throw new Error('The variable was already deleted.');
    console.log('Variable "' + key + '" deleted.');
  } else if (command === 'import') {
    const action = options.get('action-on-existing-key') ?? 'overwrite';
    if (!['overwrite', 'fail', 'skip'].includes(action)) throw new Error('Choose overwrite, fail, or skip for existing keys.');
    const data = await readAdminFile(key, ['json', 'yaml', 'env']);
    if (!isAdminObject(data)) throw new Error('Variable imports must be an object.');
    const variables = Object.entries(data).map(([name, value]) => parseVariable(name, value));
    if (action === 'fail') {
      const existing: string[] = [];
      for (const variable of variables) if (await store.getVariable(variable.key) !== null) existing.push(variable.key);
      if (existing.length > 0) throw new Error('Variables already exist: ' + existing.join(', ') + '.');
    }
    let imported = 0;
    for (const variable of variables) {
      if (action === 'overwrite') {
        await store.setVariable(variable.key, variable.value, variable.description, new Date(), variable.teamName);
        imported++;
      } else if (await store.createVariable(variable.key, variable.value, variable.description, new Date(), variable.teamName ?? null) !== null) imported++;
      else if (action === 'fail') throw new Error('A variable was created concurrently. Retry the import.');
    }
    console.log('Imported ' + imported + ' of ' + variables.length + ' variable(s).');
  } else if (command === 'export') {
    const variables = await collectPages(undefined, 0, (limit, offset) => store.listVariables({ limit, offset }));
    await writeAdminJson(key, Object.fromEntries(variables.map((variable) => [variable.key, exportVariable(variable)])));
  }
}

function poolRow(pool: PoolRecord) {
  return {
    pool: pool.poolName, slots: pool.slots, description: pool.description, include_deferred: pool.includeDeferred,
    occupied_slots: pool.occupiedSlots, running_slots: pool.runningSlots, queued_slots: pool.queuedSlots,
    scheduled_slots: pool.scheduledSlots, deferred_slots: pool.deferredSlots, open_slots: pool.openSlots,
    team_name: pool.teamName ?? null,
  };
}

async function savePool(store: MetadataStore, pool: PoolConfiguration): Promise<void> {
  if (await store.tryCreatePool(pool)) return;
  if (!await store.updatePool(pool.poolName, pool)) throw new Error('The pool changed while it was being saved.');
}

function parseSlots(value: string): number {
  if (!/^(?:-1|\d+)$/u.test(value) || !Number.isSafeInteger(Number(value))) {
    throw new Error('Pool slots must be -1 or a non-negative safe integer.');
  }
  return Number(value);
}

function parsePool(poolName: string, value: JsonValue): PoolConfiguration {
  if (poolName.trim().length === 0 || poolName.length > 256 || !isAdminObject(value) ||
      typeof value.slots !== 'number' || !Number.isSafeInteger(value.slots) || value.slots < -1 ||
      (value.description !== undefined && value.description !== null && typeof value.description !== 'string') ||
      (value.include_deferred !== undefined && typeof value.include_deferred !== 'boolean') ||
      (value.team_name !== undefined && value.team_name !== null && typeof value.team_name !== 'string')) {
    throw new Error('A pool entry has an invalid name, slots, description, include_deferred, or team_name value.');
  }
  return {
    poolName, slots: value.slots, description: value.description ?? null, includeDeferred: value.include_deferred ?? false,
    ...(value.team_name === undefined ? {} : { teamName: value.team_name }),
  };
}

function parseVariable(key: string, input: JsonValue): Pick<VariableRecord, 'key' | 'value' | 'description'> & { teamName?: string | null } {
  if (key.trim().length === 0 || key.length > 250) throw new Error('Variable keys must contain 1 to 250 characters.');
  const wrapped = isAdminObject(input) && Object.hasOwn(input, 'value');
  const value = wrapped ? input.value! : input;
  const description = wrapped ? input.description ?? null : null;
  if (description !== null && (typeof description !== 'string' || description.length > 5_000)) {
    throw new Error('Variable descriptions must be strings of at most 5000 characters.');
  }
  const teamName = wrapped ? input.team_name : undefined;
  if (teamName !== undefined && teamName !== null && typeof teamName !== 'string') {
    throw new Error('Variable team names must be strings or null.');
  }
  return { key, value: typeof value === 'string' ? value : JSON.stringify(value), description,
    ...(teamName === undefined ? {} : { teamName }) };
}

function exportVariable(variable: VariableRecord): JsonValue {
  let value: JsonValue = variable.value;
  try {
    const parsed = cloneJsonValue(JSON.parse(variable.value) as unknown, 'Variable value');
    if (typeof parsed !== 'string') value = parsed;
  } catch { /* Plain strings remain unchanged. */ }
  if (variable.teamName !== null || variable.description !== null || (isAdminObject(value) && Object.hasOwn(value, 'value'))) {
    return { value, description: variable.description, ...(variable.teamName === null ? {} : { team_name: variable.teamName }) };
  }
  return value;
}

function parseJsonInput(value: string): JsonValue {
  try { return cloneJsonValue(JSON.parse(value) as unknown, 'Variable value'); }
  catch { throw new Error('The variable value is not valid JSON.'); }
}

export function parseAdminOptions(arguments_: readonly string[], spec: CommandSpec) {
  const options = new Map<string, string>();
  const positional: string[] = [];
  const values = new Set([...(spec.values ?? []), 'database', 'provider-config']);
  const flags = new Set([...(spec.flags ?? []), 'verbose']);
  for (let index = 0; index < arguments_.length; index++) {
    const argument = arguments_[index]!;
    if (argument === '--') { positional.push(...arguments_.slice(index + 1)); break; }
    if (argument === '-' || !argument.startsWith('-') || /^-\d+$/u.test(argument)) { positional.push(argument); continue; }
    const separator = argument.indexOf('=');
    const name = separator < 0 ? argument : argument.slice(0, separator);
    const key = aliases[name] ?? (name.startsWith('--') ? name.slice(2) : '');
    if ((!values.has(key) && !flags.has(key)) || options.has(key)) throw new Error('Unknown or repeated option "' + name + '".');
    if (flags.has(key)) {
      if (separator >= 0) throw new Error('Option "' + name + '" does not take a value.');
      options.set(key, 'true');
    } else {
      const value = separator < 0 ? arguments_[++index] : argument.slice(separator + 1);
      if (value === undefined || (separator < 0 && value.startsWith('--'))) throw new Error('Option "' + name + '" requires a value.');
      options.set(key, value);
    }
  }
  return { options, positional };
}
