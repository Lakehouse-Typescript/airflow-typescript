import { cliName } from './cli-name.js';
import { stringify as stringifyYaml } from 'yaml';
import { adminFileFormat, isAdminObject, readAdminFile, writeAdminJson, writeAdminText } from './admin-cli-files.js';
import type { AdminFileFormat } from './admin-cli-files.js';
import { parseAdminOptions } from './admin-cli.js';
import type { CommandSpec } from './admin-cli.js';
import { loadAirflowPluginsFromConfig } from './airflow-plugin.js';
import { collectPages, confirmAction, printRows, requireArguments } from './cli-common.js';
import type { Output } from './cli-common.js';
import {
  collectProviderConnectionTestProviders, collectProviderDefaultConnections,
} from './connection-provider.js';
import type { ConnectionProvider } from './connection-provider.js';
import { createConnectionTestProviderMap, testConnection } from './connection-testing.js';
import { createMetadataStore, validateConnectionInput } from './storage/metadata-store.js';
import type { ConnectionInput, ConnectionRecord, MetadataStore } from './storage/metadata-store.js';
import { getConnectionFromEnvironment } from './task-client.js';
import { cloneJsonValue } from './triggers.js';
import type { JsonValue } from './triggers.js';
import { loadProviderConfigModule } from './provider-config-module.js';
import type { ConnectionResult } from './types.js';

const commands: Readonly<Record<string, CommandSpec>> = {
  list: { usage: 'list [--show-values] [--include-secrets] [--output table|json|yaml|plain]', minimum: 0, maximum: 0,
    values: ['output'], flags: ['show-values', 'include-secrets'] },
  get: { usage: 'get ID [--team-name NAME] [--include-secrets] [--output table|json|yaml|plain]', minimum: 1, maximum: 1,
    values: ['output', 'team-name'], flags: ['include-secrets'] },
  add: { usage: 'add ID --conn-type TYPE [connection options] [--team-name NAME] | --conn-json JSON | --conn-uri URI', minimum: 1, maximum: 1,
    values: ['conn-type', 'conn-description', 'conn-host', 'conn-login', 'conn-password', 'conn-port', 'conn-schema',
      'conn-extra', 'conn-json', 'conn-uri', 'team-name'] },
  delete: { usage: 'delete ID [--yes]', minimum: 1, maximum: 1, flags: ['yes'] },
  import: { usage: 'import FILE [--overwrite] [--file-format json|yaml|env]', minimum: 1, maximum: 1,
    values: ['file-format'], flags: ['overwrite'] },
  export: { usage: 'export FILE --include-secrets [--file-format json|yaml|env]', minimum: 1, maximum: 1,
    values: ['file-format'], flags: ['include-secrets'] },
  test: { usage: 'test ID [--team-name NAME]', minimum: 1, maximum: 1, values: ['team-name'] },
  'create-default-connections': { usage: 'create-default-connections', minimum: 0, maximum: 0 },
};

interface DisplayConnection {
  readonly input: ConnectionInput;
  readonly encrypted: boolean | null;
  readonly extraEncrypted: boolean | null;
}

export async function runConnectionCli(arguments_: readonly string[]): Promise<void> {
  const [command, ...rest] = arguments_;
  if (command === undefined || command === '--help' || command === '-h') {
    console.log(`Usage: ${cliName} connections <command> [options]`);
    for (const spec of Object.values(commands)) console.log(`  ${cliName} connections ` + spec.usage);
    console.log('All commands accept --database URL and --provider-config MODULE.');
    return;
  }
  if (!Object.hasOwn(commands, command)) throw new Error('Unknown connections command "' + command + '".');
  const spec = commands[command]!;
  if (rest.includes('--help') || rest.includes('-h')) {
    console.log(`Usage: ${cliName} connections ` + spec.usage + ' [--database URL] [--provider-config MODULE]');
    return;
  }
  const { options, positional } = parseAdminOptions(rest, spec);
  requireArguments(positional, spec.minimum, spec.maximum);
  const output = options.get('output') ?? 'table';
  if (!['table', 'json', 'yaml', 'plain'].includes(output)) throw new Error('--output must be table, json, yaml, or plain.');
  if (command === 'list' && options.has('include-secrets') && !options.has('show-values')) {
    throw new Error('--include-secrets requires --show-values when listing connections.');
  }
  if (command === 'export' && !options.has('include-secrets')) {
    throw new Error('Connection exports contain credentials. Add --include-secrets to export them.');
  }
  const format = options.get('file-format');
  if (format !== undefined && !['json', 'yaml', 'env'].includes(format)) {
    throw new Error('--file-format must be json, yaml, or env.');
  }
  if (command === 'test' && process.env.AIRFLOW__CORE__TEST_CONNECTION?.trim().toLowerCase() !== 'enabled') {
    throw new Error('Connection testing is disabled. Set AIRFLOW__CORE__TEST_CONNECTION=Enabled to enable it.');
  }
  await loadAirflowPluginsFromConfig(options.get('provider-config'));
  const store = createMetadataStore(options.get('database'));
  try {
    await store.initialize();
    if (options.has('verbose')) console.error('Reading connection metadata.');
    const id = positional[0]!;
    if (command === 'list') {
      const connections = await collectPages(undefined, 0, (limit, offset) => store.listConnections({ limit, offset }));
      const show = options.has('show-values');
      const rows = connections.map((connection) => show
        ? displayRow(fromRecord(connection), options.has('include-secrets'))
        : { conn_id: connection.connectionId, conn_type: connection.connType });
      printRows(rows, show ? fullColumns : ['conn_id', 'conn_type'], output as Output);
    } else if (command === 'get') {
      const connection = await resolveConnection(store, id, options.get('team-name'));
      if (connection === null) throw new Error('Connection "' + id + '" was not found.');
      printRows([displayRow(connection, options.has('include-secrets'))], fullColumns, output as Output);
    } else if (command === 'add') {
      const input = await connectionFromOptions(id, options);
      if (await store.createConnection(input) === null) throw new Error('Connection "' + id + '" already exists.');
      console.log('Connection "' + id + '" created.');
    } else if (command === 'delete') {
      if (await store.getConnection(id) === null) throw new Error('Stored connection "' + id + '" was not found.');
      await confirmAction('Delete connection "' + id + '"?', options.has('yes'));
      if (!await store.deleteConnection(id)) throw new Error('The connection was already deleted.');
      console.log('Connection "' + id + '" deleted.');
    } else if (command === 'import') {
      await importConnections(store, id, options.has('overwrite'), format as AdminFileFormat | undefined);
    } else if (command === 'export') {
      await exportConnections(store, id, format);
    } else if (command === 'test') {
      const connection = await resolveConnection(store, id, options.get('team-name'));
      if (connection === null) throw new Error('Connection "' + id + '" was not found.');
      const providers = await loadConnectionProviders(options.get('provider-config'));
      const testers = createConnectionTestProviderMap(collectProviderConnectionTestProviders(providers));
      const result = await testConnection(toResult(connection.input), testers);
      console.log(result.message);
      if (!result.status) process.exitCode = 1;
    } else if (command === 'create-default-connections') {
      const providers = await loadConnectionProviders(options.get('provider-config'));
      const defaults = collectProviderDefaultConnections(providers);
      await store.createDefaultConnections(defaults);
      console.log('Ensured ' + defaults.length + ' provider default connection(s).');
    }
  } finally { await store.close(); }
}

const fullColumns = ['conn_id', 'conn_type', 'description', 'host', 'schema', 'login', 'password', 'port', 'extra',
  'is_encrypted', 'is_extra_encrypted', 'team_name'];

function displayRow(connection: DisplayConnection, includeSecrets: boolean) {
  const input = connection.input;
  return {
    conn_id: input.connectionId, conn_type: input.connType, description: input.description ?? null,
    host: input.host ?? null, schema: input.schema ?? null, login: input.login ?? null,
    password: includeSecrets || !input.password ? input.password ?? null : '***', port: input.port ?? null,
    extra: includeSecrets || input.extra == null ? input.extra ?? null : '***',
    is_encrypted: connection.encrypted, is_extra_encrypted: connection.extraEncrypted, team_name: input.teamName ?? null,
  };
}

function fromRecord(record: ConnectionRecord): DisplayConnection {
  return {
    input: {
      connectionId: record.connectionId, connType: record.connType, description: record.description,
      host: record.host, schema: record.schema, login: record.login, password: record.password,
      port: record.port, extra: record.extra, teamName: record.teamName,
    },
    encrypted: record.isEncrypted, extraEncrypted: record.isExtraEncrypted,
  };
}

function fromResult(result: ConnectionResult): ConnectionInput {
  return {
    connectionId: result.id, connType: result.type, description: result.description ?? null,
    host: result.host, schema: result.schema, login: result.login, password: result.password,
    port: result.port, extra: result.extra,
  };
}

function toResult(input: ConnectionInput): ConnectionResult {
  return {
    id: input.connectionId, type: input.connType, description: input.description ?? null,
    host: input.host ?? null, schema: input.schema ?? null, login: input.login ?? null,
    password: input.password ?? null, port: input.port ?? null, extra: input.extra ?? null,
  };
}

async function resolveConnection(store: MetadataStore, id: string, teamName?: string): Promise<DisplayConnection | null> {
  const environment = getConnectionFromEnvironment(id, process.env, teamName ?? null);
  if (environment !== null) return { input: { ...fromResult(environment), ...(teamName === undefined ? {} : { teamName }) },
    encrypted: null, extraEncrypted: null };
  const stored = await store.getConnection(id);
  if (stored !== null && teamName !== undefined && stored.teamName !== null && stored.teamName !== teamName) return null;
  return stored === null ? null : fromRecord(stored);
}

async function connectionFromOptions(id: string, options: ReadonlyMap<string, string>): Promise<ConnectionInput> {
  const json = options.get('conn-json');
  const uri = options.get('conn-uri');
  const fields = ['conn-type', 'conn-host', 'conn-login', 'conn-password', 'conn-port', 'conn-schema'];
  if ((json !== undefined && uri !== undefined) ||
      ((json !== undefined || uri !== undefined) && fields.some((field) => options.has(field))) ||
      (json !== undefined && options.has('conn-extra'))) {
    throw new Error('Choose connection fields, --conn-json, or --conn-uri.');
  }
  let input: ConnectionInput;
  if (json !== undefined) {
    const value = json === '-' ? await readAdminFile('-', ['json']) : parseConnectionJson(json);
    input = parseConnectionEntry(id, value);
  } else if (uri !== undefined) {
    input = parseConnectionEntry(id, uri);
  } else {
    const connType = options.get('conn-type');
    if (connType === undefined || connType.trim().length === 0) throw new Error('Provide --conn-type, --conn-json, or --conn-uri.');
    const port = options.get('conn-port');
    if (port !== undefined && (!/^\d+$/u.test(port) || !Number.isSafeInteger(Number(port)) || Number(port) > 65535)) {
      throw new Error('--conn-port must be an integer from 0 through 65535.');
    }
    input = {
      connectionId: id, connType, host: options.get('conn-host') ?? null, login: options.get('conn-login') ?? null,
      password: options.get('conn-password') ?? null, schema: options.get('conn-schema') ?? null,
      port: port === undefined ? null : Number(port),
    };
  }
  if (options.has('conn-description')) input = { ...input, description: options.get('conn-description')! };
  if (options.has('conn-extra')) input = { ...input, extra: parseExtra(options.get('conn-extra')!) };
  if (options.has('team-name')) input = { ...input, teamName: options.get('team-name')! };
  validateConnectionInput(input);
  return input;
}

function parseConnectionEntry(id: string, value: JsonValue): ConnectionInput {
  if (typeof value === 'string') {
    if (value.trimStart().startsWith('{')) return parseConnectionEntry(id, parseConnectionJson(value));
    const environment = { ['AIRFLOW_CONN_' + id.toUpperCase()]: value };
    const connection = getConnectionFromEnvironment(id, environment);
    if (connection === null) throw new Error('The connection URI is invalid.');
    const input = fromResult(connection);
    validateConnectionInput(input);
    return input;
  }
  if (!isAdminObject(value)) throw new Error('A connection must be a JSON object or URI.');
  const embeddedId = value.conn_id ?? value.connection_id;
  if (embeddedId !== undefined && embeddedId !== id) throw new Error('The connection ID must match its entry name.');
  const connType = value.conn_type ?? value.type;
  if (typeof connType !== 'string' || connType.trim().length === 0) throw new Error('A connection type is required.');
  const stringField = (name: string): string | null => {
    const field = value[name];
    if (field === undefined || field === null) return null;
    if (typeof field !== 'string') throw new Error('Connection ' + name + ' must be a string or null.');
    return field;
  };
  const port = value.port ?? null;
  if (port !== null && (typeof port !== 'number' || !Number.isSafeInteger(port))) throw new Error('Connection port must be an integer or null.');
  const extra = value.extra == null || value.extra === '' ? null : parseExtra(value.extra);
  const input: ConnectionInput = {
    connectionId: id, connType, description: stringField('description'), host: stringField('host'),
    schema: stringField('schema'), login: stringField('login'), password: stringField('password'), port, extra,
    ...(Object.hasOwn(value, 'team_name') ? { teamName: stringField('team_name') } : {}),
  };
  validateConnectionInput(input);
  return input;
}

function parseConnectionJson(value: string): JsonValue {
  try { return cloneJsonValue(JSON.parse(value) as unknown, 'Connection'); }
  catch { throw new Error('Connection JSON is invalid.'); }
}

function parseExtra(value: JsonValue): Readonly<Record<string, unknown>> {
  const parsed = typeof value === 'string' ? parseConnectionJson(value) : value;
  if (!isAdminObject(parsed)) throw new Error('Connection extra must be a JSON object.');
  return parsed;
}

async function importConnections(store: MetadataStore, path: string, overwrite: boolean, requestedFormat?: AdminFileFormat): Promise<void> {
  const format = requestedFormat ?? adminFileFormat(path);
  const data = await readAdminFile(path, ['json', 'yaml', 'env'], format);
  if (!isAdminObject(data)) throw new Error('Connection imports must be an object.');
  const inputs = new Map<string, ConnectionInput>();
  const teams = format === 'env' ? await store.listTeams() : [];
  for (const [entry, value] of Object.entries(data)) {
    let id = format === 'env' && entry.toUpperCase().startsWith('AIRFLOW_CONN_') ? entry.slice(13) : entry;
    let parsed = value;
    if (format === 'env' && typeof value === 'string' && value.trimStart().startsWith('{')) parsed = parseConnectionJson(value);
    let teamName: string | undefined;
    if (format === 'env' && entry.toUpperCase().startsWith('AIRFLOW_CONN__') && id.includes('___')) {
      const declaredTeam = isAdminObject(parsed) && typeof parsed.team_name === 'string' ? parsed.team_name : undefined;
      const matchingTeams = (declaredTeam === undefined ? teams : [declaredTeam])
        .filter((team) => id.toUpperCase().startsWith('_' + team.toUpperCase() + '___'));
      if (matchingTeams.length !== 1) throw new Error('The connection environment name must identify one existing team.');
      teamName = matchingTeams[0]!;
      id = id.slice(teamName.length + 4);
    }
    if (format === 'env' && isAdminObject(parsed)) {
      const embedded = parsed.conn_id ?? parsed.connection_id;
      if (typeof embedded === 'string' && embedded.toUpperCase() === id.toUpperCase()) id = embedded;
    }
    if (inputs.has(id)) throw new Error('The import contains a duplicate connection ID.');
    const input = parseConnectionEntry(id, parsed);
    if (teamName !== undefined && input.teamName != null && input.teamName !== teamName) {
      throw new Error('The connection team must match its environment name.');
    }
    inputs.set(id, teamName === undefined ? input : { ...input, teamName });
  }
  let imported = 0;
  for (const input of inputs.values()) {
    if (await store.createConnection(input) !== null) { imported++; continue; }
    if (!overwrite) continue;
    const { connectionId, ...changes } = input;
    if (await store.updateConnection(connectionId, changes) === null) throw new Error('A connection changed during import.');
    imported++;
  }
  console.log('Imported ' + imported + ' of ' + inputs.size + ' connection(s).');
}

async function exportConnections(store: MetadataStore, path: string, requestedFormat: string | undefined): Promise<void> {
  const format = requestedFormat ?? adminFileFormat(path);
  if (!['json', 'yaml', 'env'].includes(format)) throw new Error('--file-format must be json, yaml, or env.');
  const records = await collectPages(undefined, 0, (limit, offset) => store.listConnections({ limit, offset }));
  const entries = records.map((record) => {
    const input = fromRecord(record).input;
    const value = {
      conn_type: input.connType, description: input.description ?? null, host: input.host ?? null,
      schema: input.schema ?? null, login: input.login ?? null, password: input.password ?? null,
      port: input.port ?? null, extra: input.extra == null ? null : JSON.stringify(input.extra),
      team_name: input.teamName ?? null,
    };
    return [input.connectionId, value] as const;
  });
  if (format === 'json') {
    await writeAdminJson(path, Object.fromEntries(entries));
  } else if (format === 'yaml') {
    await writeAdminText(path, stringifyYaml(Object.fromEntries(entries)));
  } else {
    const names = new Set<string>();
    const lines = entries.map(([id, value]) => {
      if (!/^[A-Za-z_][A-Za-z0-9_]*$/u.test(id) || id.includes('___')) {
        throw new Error('Use JSON or YAML for connection IDs that cannot be environment names.');
      }
      if (value.team_name !== null && !/^[A-Za-z_][A-Za-z0-9_]*$/u.test(value.team_name)) {
        throw new Error('Use JSON or YAML for team names that cannot be environment names.');
      }
      const name = 'AIRFLOW_CONN_' + (value.team_name === null ? '' : '_' + value.team_name.toUpperCase() + '___') + id.toUpperCase();
      if (names.has(name)) throw new Error('Connection IDs must be unique ignoring case for environment export.');
      names.add(name);
      const json = JSON.stringify({
        conn_id: id, ...value, extra: value.extra === null ? null : JSON.parse(value.extra) as unknown,
      }).replaceAll("'", '\\u0027');
      return name + "='" + json + "'";
    });
    await writeAdminText(path, lines.join('\n') + (lines.length === 0 ? '' : '\n'));
  }
}

async function loadConnectionProviders(path?: string): Promise<readonly ConnectionProvider[]> {
  const module = await loadProviderConfigModule(path);
  const providers = module.connectionProviders ?? [];
  if (!Array.isArray(providers)) throw new Error('connectionProviders must be an array.');
  return providers as readonly ConnectionProvider[];
}
