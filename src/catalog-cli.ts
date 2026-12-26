import { cliName } from './cli-name.js';
import { collectAirflowPlugins } from './airflow-plugin.js';
import type { AirflowPluginDefinition, AirflowPluginImportError } from './airflow-plugin.js';
import { parseAdminOptions } from './admin-cli.js';
import type { CommandSpec } from './admin-cli.js';
import { printRows, requireArguments } from './cli-common.js';
import type { Output } from './cli-common.js';
import { collectAirflowProviderMetadata } from './connection-provider.js';
import type { ConnectionProvider } from './connection-provider.js';
import { getAirflowConfigEnvironmentValue, getAirflowRuntimeConfig, resolveApiHost, resolveApiPort, resolveMetadataDatabaseUrl } from './config.js';
import { loadProviderConfigModule } from './provider-config-module.js';
import { sensitiveNameMatcher } from './rendered-fields.js';

const configCommands: Readonly<Record<string, CommandSpec>> = {
  list: { usage: 'list [--section NAME] [--show-values] [--include-secrets]', minimum: 0, maximum: 0,
    values: ['section'], flags: ['show-values', 'include-secrets'] },
  'get-value': { usage: 'get-value SECTION OPTION [--include-secrets]', minimum: 2, maximum: 2, flags: ['include-secrets'] },
};
const providerCommands: Readonly<Record<string, CommandSpec>> = {
  list: { usage: 'list', minimum: 0, maximum: 0 },
  get: { usage: 'get PACKAGE [--full]', minimum: 1, maximum: 1, flags: ['full'] },
};
const pluginCommands: Readonly<Record<string, CommandSpec>> = {
  list: { usage: 'list', minimum: 0, maximum: 0 },
  'import-errors': { usage: 'import-errors', minimum: 0, maximum: 0 },
};

export async function runCatalogCli(kind: 'config' | 'providers' | 'plugins', arguments_: readonly string[]): Promise<void> {
  const commands = kind === 'config' ? configCommands : kind === 'providers' ? providerCommands : pluginCommands;
  const hasCommand = arguments_[0] !== undefined && !arguments_[0].startsWith('-');
  if ((arguments_[0] === '--help' || arguments_[0] === '-h') || (arguments_.length === 0 && kind !== 'plugins')) {
    console.log(`Usage: ${cliName} ` + kind + ' <command> [options]');
    for (const spec of Object.values(commands)) console.log(`  ${cliName} ` + kind + ' ' + spec.usage);
    console.log('All commands accept --output table|json|yaml|plain.');
    return;
  }
  const command = hasCommand ? arguments_[0]! : 'list';
  const rest = hasCommand ? arguments_.slice(1) : arguments_;
  if (!Object.hasOwn(commands, command)) throw new Error('Unknown ' + kind + ' command "' + command + '".');
  const spec = commands[command]!;
  if (rest.includes('--help') || rest.includes('-h')) {
    console.log(`Usage: ${cliName} ` + kind + ' ' + spec.usage + ' [--output table|json|yaml|plain]');
    return;
  }
  const { options, positional } = parseAdminOptions(rest, { ...spec, values: [...(spec.values ?? []), 'output'] });
  requireArguments(positional, spec.minimum, spec.maximum);
  if (options.has('database') || (kind === 'config' && options.has('provider-config'))) {
    throw new Error('This command does not use the supplied database or provider configuration option.');
  }
  const output = options.get('output') ?? 'table';
  if (!['table', 'json', 'yaml', 'plain'].includes(output)) throw new Error('--output must be table, json, yaml, or plain.');
  if (kind === 'config') {
    await printConfig(command, positional, options, output as Output);
    return;
  }
  const module = await loadProviderConfigModule(options.get('provider-config'));
  if (kind === 'providers') {
    const providers = module.connectionProviders ?? [];
    if (!Array.isArray(providers)) throw new Error('connectionProviders must be an array.');
    const catalog = collectAirflowProviderMetadata(providers as readonly ConnectionProvider[]);
    const selected = command === 'get' ? catalog.filter((provider) => provider.packageName === positional[0]) : catalog;
    if (command === 'get' && selected.length === 0) throw new Error('Provider "' + positional[0] + '" was not found.');
    const full = command === 'get' && options.has('full');
    const columns = ['package_name', 'description', 'version', 'documentation_url', ...(full ? ['provider_info'] : [])];
    printRows(selected.map((provider) => ({ package_name: provider.packageName, description: provider.description,
      version: provider.version, documentation_url: provider.documentationUrl, provider_info: provider.providerInfo })), columns, output as Output);
    return;
  }
  const plugins = module.airflowPlugins ?? [];
  const errors = module.pluginImportErrors ?? [];
  if (!Array.isArray(plugins) || !Array.isArray(errors)) throw new Error('airflowPlugins and pluginImportErrors must be arrays.');
  const catalog = collectAirflowPlugins(plugins as readonly AirflowPluginDefinition[], errors as readonly AirflowPluginImportError[]);
  if (command === 'import-errors') printRows(catalog.importErrors.map((entry) => ({ ...entry })), ['source', 'error'], output as Output);
  else {
    const columns = output === 'json' || output === 'yaml' ? [
      'name', 'team_name', 'macros', 'flask_blueprints', 'fastapi_apps', 'fastapi_root_middlewares', 'external_views',
      'react_apps', 'ui_actions', 'appbuilder_views', 'appbuilder_menu_items', 'global_operator_extra_links',
      'operator_extra_links', 'source', 'listeners', 'timetables',
    ] : ['name', 'source', 'team_name', 'macros'];
    printRows(catalog.plugins.map((plugin) => ({ ...plugin })), columns, output as Output);
  }
}

async function printConfig(
  command: string, args: readonly string[], options: ReadonlyMap<string, string>, output: Output,
): Promise<void> {
  if (command === 'list' && options.has('include-secrets') && !options.has('show-values')) {
    throw new Error('--include-secrets requires --show-values.');
  }
  const portValue = resolveApiPort();
  const port = portValue === undefined ? 8080 : Number(portValue);
  if (!Number.isSafeInteger(port) || port < 1 || port > 65_535) throw new RangeError('API port must be an integer from 1 through 65535.');
  const sections = getAirflowRuntimeConfig(resolveApiHost() ?? '127.0.0.1', port);
  const sectionName = command === 'get-value' ? args[0] : options.get('section');
  const selected = sectionName === undefined ? sections : sections.filter((section) => section.name === sectionName.toLowerCase());
  if (selected.length === 0) throw new Error('Configuration section "' + sectionName + '" was not found.');
  const includeSecrets = options.has('include-secrets');
  const sensitive = sensitiveNameMatcher();
  const valueFor = (section: string, key: string, value: string): string => {
    const privateOption = key === 'fernet_key' || key === 'sql_alchemy_conn' || sensitive(key);
    if (privateOption && !includeSecrets) return '< hidden >';
    if (includeSecrets && section === 'core' && key === 'fernet_key') return getAirflowConfigEnvironmentValue(section, key) ?? '';
    if (includeSecrets && section === 'database' && key === 'sql_alchemy_conn') {
      return getAirflowConfigEnvironmentValue(section, key) ?? resolveMetadataDatabaseUrl();
    }
    return value;
  };
  if (command === 'get-value') {
    const section = selected[0]!;
    const option = section.options.find((entry) => entry.key === args[1]!.toLowerCase());
    if (option === undefined) throw new Error('Configuration option [' + section.name + '/' + args[1] + '] was not found.');
    const value = valueFor(section.name, option.key, option.value);
    if (value === '< hidden >' && !includeSecrets) throw new Error('Use --include-secrets to display this configuration value.');
    if (!options.has('output')) console.log(value);
    else printRows([{ section: section.name, option: option.key, value }], ['section', 'option', 'value'], output);
    return;
  }
  const showValues = options.has('show-values');
  const rows = selected.flatMap((section) => section.options.map((option) => ({ section: section.name, option: option.key,
    value: showValues ? valueFor(section.name, option.key, option.value) : null })));
  printRows(rows, showValues ? ['section', 'option', 'value'] : ['section', 'option'], output);
}
