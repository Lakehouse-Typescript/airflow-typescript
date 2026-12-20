import { resolve } from 'node:path';
import { pathToFileURL } from 'node:url';
import { registerTimetable } from './timetable/custom.js';
import type { TimetableFactory } from './timetable/custom.js';
import { registerPartitionMapper } from './partition-mappers/custom.js';
import type { PartitionMapperFactory } from './partition-mappers/custom.js';
import { registerPartitionWindow } from './partition-mappers/windows.js';
import type { PartitionWindowFactory } from './partition-mappers/windows.js';
import { registerYamlDagOperator, registerYamlDagTaskHandler } from './yaml-dag-registry.js';
import type { YamlDagOperator } from './yaml-dag-registry.js';
import type { TaskCallable } from './task.js';

export type AirflowPluginDescriptor = Readonly<Record<string, unknown>>;

export type AirflowPluginMacroFunction = (...arguments_: any[]) => any;
export type AirflowPluginMacros =
  | readonly (string | AirflowPluginMacroFunction)[]
  | Readonly<Record<string, AirflowPluginMacroFunction>>;

export interface AirflowPluginDefinition {
  readonly name: string;
  readonly source?: string;
  readonly teamName?: string | null;
  readonly macros?: AirflowPluginMacros;
  readonly flaskBlueprints?: readonly string[];
  readonly fastApiApps?: readonly AirflowPluginDescriptor[];
  readonly fastApiRootMiddlewares?: readonly AirflowPluginDescriptor[];
  readonly externalViews?: readonly AirflowPluginDescriptor[];
  readonly reactApps?: readonly AirflowPluginDescriptor[];
  readonly uiActions?: readonly AirflowPluginDescriptor[];
  readonly appBuilderViews?: readonly AirflowPluginDescriptor[];
  readonly appBuilderMenuItems?: readonly AirflowPluginDescriptor[];
  readonly globalOperatorExtraLinks?: readonly string[];
  readonly operatorExtraLinks?: readonly string[];
  readonly listeners?: readonly string[];
  readonly timetables?: readonly string[];
}

let registeredTemplateMacros: Readonly<Record<string, Readonly<Record<string, AirflowPluginMacroFunction>>>> =
  Object.freeze({});

export function registerAirflowPluginMacros(definitions: readonly AirflowPluginDefinition[]): void {
  if (!Array.isArray(definitions)) {
    throw new TypeError('Airflow plugins must be provided as an array.');
  }
  const pluginNames = new Set<string>();
  const pluginMacros = new Map<string, Readonly<Record<string, AirflowPluginMacroFunction>>>();
  for (const definition of definitions) {
    if (definition === null || typeof definition !== 'object' || Array.isArray(definition)) {
      throw new TypeError('Airflow plugin definitions must be objects.');
    }
    const name = requiredPluginString(definition.name, 'name');
    if (pluginNames.has(name)) {
      throw new TypeError(`Airflow plugin "${name}" is registered more than once.`);
    }
    pluginNames.add(name);
    pluginMacros.set(name, normalizePluginMacroFunctions(definition.macros, name));
  }
  registeredTemplateMacros = Object.freeze(Object.fromEntries(
    [...pluginMacros.entries()]
      .sort(([left], [right]) => comparePluginText(left, right))
      .map(([name, macros]) => [name, macros]),
  ));
}

export function getAirflowPluginMacros(): Readonly<
  Record<string, Readonly<Record<string, AirflowPluginMacroFunction>>>
> {
  return registeredTemplateMacros;
}

export async function loadAirflowPluginsFromConfig(configPath?: string): Promise<void> {
  const configuredPath = configPath ?? process.env.AIRFLOW_TS_PROVIDER_CONFIG;
  if (configuredPath === undefined) {
    registerAirflowPluginMacros([]);
    return;
  }
  if (configuredPath.trim().length === 0) {
    throw new TypeError('Airflow provider config path must not be empty.');
  }
  const moduleUrl = pathToFileURL(resolve(configuredPath)).href;
  const loadedModule: unknown = await import(moduleUrl);
  if (typeof loadedModule !== 'object' || loadedModule === null) {
    throw new TypeError(`Provider config module "${configuredPath}" must export an object.`);
  }
  const moduleExports = loadedModule as Record<string, unknown>;
  const pluginDefinitions = moduleExports.airflowPlugins ?? [];
  if (!Array.isArray(pluginDefinitions)) {
    throw new TypeError(`Provider config module "${configuredPath}" airflowPlugins must be an array.`);
  }
  registerAirflowPluginMacros(pluginDefinitions as readonly AirflowPluginDefinition[]);
  const timetableFactories = moduleExports.timetableFactories === undefined ? {} : moduleExports.timetableFactories;
  if (timetableFactories === null || typeof timetableFactories !== 'object' || Array.isArray(timetableFactories)) {
    throw new TypeError(`Provider config module "${configuredPath}" timetableFactories must be an object.`);
  }
  for (const [type, factory] of Object.entries(timetableFactories)) {
    registerTimetable(type, factory as TimetableFactory);
  }
  const mapperFactories = moduleExports.partitionMapperFactories === undefined ? {} : moduleExports.partitionMapperFactories;
  if (mapperFactories === null || typeof mapperFactories !== 'object' || Array.isArray(mapperFactories)) {
    throw new TypeError(`Provider config module "${configuredPath}" partitionMapperFactories must be an object.`);
  }
  for (const [type, factory] of Object.entries(mapperFactories)) {
    registerPartitionMapper(type, factory as PartitionMapperFactory);
  }
  const windowFactories = moduleExports.partitionWindowFactories === undefined ? {} : moduleExports.partitionWindowFactories;
  if (windowFactories === null || typeof windowFactories !== 'object' || Array.isArray(windowFactories)) {
    throw new TypeError(`Provider config module "${configuredPath}" partitionWindowFactories must be an object.`);
  }
  for (const [type, factory] of Object.entries(windowFactories)) {
    registerPartitionWindow(type, factory as PartitionWindowFactory);
  }
  const yamlOperators = moduleExports.yamlDagOperators === undefined ? {} : moduleExports.yamlDagOperators;
  if (yamlOperators === null || typeof yamlOperators !== 'object' || Array.isArray(yamlOperators)) {
    throw new TypeError(`Provider config module "${configuredPath}" yamlDagOperators must be an object.`);
  }
  for (const [name, operator] of Object.entries(yamlOperators)) {
    registerYamlDagOperator(name, operator as YamlDagOperator);
  }
  const yamlHandlers = moduleExports.yamlDagTaskHandlers === undefined ? {} : moduleExports.yamlDagTaskHandlers;
  if (yamlHandlers === null || typeof yamlHandlers !== 'object' || Array.isArray(yamlHandlers)) {
    throw new TypeError(`Provider config module "${configuredPath}" yamlDagTaskHandlers must be an object.`);
  }
  for (const [dagId, tasks] of Object.entries(yamlHandlers)) {
    if (tasks === null || typeof tasks !== 'object' || Array.isArray(tasks)) {
      throw new TypeError(`YAML DAG handlers for "${dagId}" must be an object.`);
    }
    for (const [taskId, handler] of Object.entries(tasks)) {
      registerYamlDagTaskHandler(dagId, taskId, handler as TaskCallable);
    }
  }
}

export interface AirflowPluginImportError {
  readonly source: string;
  readonly error: string;
}

export interface AirflowPluginResponse {
  readonly name: string;
  readonly team_name: string | null;
  readonly macros: readonly string[];
  readonly flask_blueprints: readonly string[];
  readonly fastapi_apps: readonly AirflowPluginDescriptor[];
  readonly fastapi_root_middlewares: readonly AirflowPluginDescriptor[];
  readonly external_views: readonly AirflowPluginDescriptor[];
  readonly react_apps: readonly AirflowPluginDescriptor[];
  readonly ui_actions: readonly AirflowPluginDescriptor[];
  readonly appbuilder_views: readonly AirflowPluginDescriptor[];
  readonly appbuilder_menu_items: readonly AirflowPluginDescriptor[];
  readonly global_operator_extra_links: readonly string[];
  readonly operator_extra_links: readonly string[];
  readonly source: string;
  readonly listeners: readonly string[];
  readonly timetables: readonly string[];
}

export function collectAirflowPlugins(
  definitions: readonly AirflowPluginDefinition[] = [],
  importErrors: readonly AirflowPluginImportError[] = [],
): {
  readonly plugins: readonly AirflowPluginResponse[];
  readonly importErrors: readonly AirflowPluginImportError[];
} {
  if (!Array.isArray(definitions)) {
    throw new TypeError('Airflow plugins must be provided as an array.');
  }
  if (!Array.isArray(importErrors)) {
    throw new TypeError('Airflow plugin import errors must be provided as an array.');
  }

  const names = new Set<string>();
  const plugins = definitions.map((definition) => {
    if (definition === null || typeof definition !== 'object' || Array.isArray(definition)) {
      throw new TypeError('Airflow plugin definitions must be objects.');
    }
    const name = requiredPluginString(definition.name, 'name');
    if (names.has(name)) {
      throw new TypeError(`Airflow plugin "${name}" is registered more than once.`);
    }
    names.add(name);
    if (definition.teamName !== undefined && definition.teamName !== null &&
        typeof definition.teamName !== 'string') {
      throw new TypeError(`Airflow plugin "${name}" teamName must be a string or null.`);
    }
    const externalViews = normalizeDescriptorList(definition.externalViews, 'externalViews', name);
    const appBuilderMenuItems = normalizeDescriptorList(
      definition.appBuilderMenuItems,
      'appBuilderMenuItems',
      name,
    );
    return Object.freeze({
      name,
      team_name: definition.teamName ?? null,
      macros: normalizePluginMacroNames(definition.macros, name),
      flask_blueprints: normalizeStringList(definition.flaskBlueprints, 'flaskBlueprints', name),
      fastapi_apps: normalizeDescriptorList(definition.fastApiApps, 'fastApiApps', name),
      fastapi_root_middlewares: normalizeDescriptorList(
        definition.fastApiRootMiddlewares,
        'fastApiRootMiddlewares',
        name,
      ),
      external_views: Object.freeze([...externalViews, ...appBuilderMenuItems]),
      react_apps: normalizeDescriptorList(definition.reactApps, 'reactApps', name),
      ui_actions: normalizeDescriptorList(definition.uiActions, 'uiActions', name),
      appbuilder_views: normalizeDescriptorList(definition.appBuilderViews, 'appBuilderViews', name),
      appbuilder_menu_items: appBuilderMenuItems,
      global_operator_extra_links: normalizeStringList(
        definition.globalOperatorExtraLinks,
        'globalOperatorExtraLinks',
        name,
      ),
      operator_extra_links: normalizeStringList(definition.operatorExtraLinks, 'operatorExtraLinks', name),
      source: definition.source === undefined ? name : requiredPluginString(definition.source, 'source'),
      listeners: normalizeStringList(definition.listeners, 'listeners', name),
      timetables: normalizeStringList(definition.timetables, 'timetables', name),
    });
  }).sort((left, right) => comparePluginText(left.name, right.name));

  const normalizedImportErrors = importErrors.map((entry) => {
    if (entry === null || typeof entry !== 'object' || Array.isArray(entry)) {
      throw new TypeError('Airflow plugin import errors must be objects.');
    }
    return Object.freeze({
      source: requiredPluginString(entry.source, 'import error source'),
      error: requiredPluginString(entry.error, 'import error message'),
    });
  });

  return Object.freeze({
    plugins: Object.freeze(plugins),
    importErrors: Object.freeze(normalizedImportErrors),
  });
}

function normalizePluginMacroNames(macros: AirflowPluginMacros | undefined, pluginName: string): readonly string[] {
  if (macros === undefined) {
    return Object.freeze([]);
  }
  if (Array.isArray(macros)) {
    const names = macros.map((macro) => typeof macro === 'string'
      ? requiredPluginString(macro, 'macros')
      : macroFunctionName(macro, pluginName));
    return Object.freeze([...new Set(names)]);
  }
  if (macros === null || typeof macros !== 'object') {
    throw new TypeError(`Airflow plugin "${pluginName}" macros must be an array or function map.`);
  }
  return Object.freeze(Object.entries(macros).map(([name, macro]) => {
    if (name.trim().length === 0 || typeof macro !== 'function') {
      throw new TypeError(`Airflow plugin "${pluginName}" macros must map non-empty names to functions.`);
    }
    return name;
  }));
}

function normalizePluginMacroFunctions(
  macros: AirflowPluginMacros | undefined,
  pluginName: string,
): Readonly<Record<string, AirflowPluginMacroFunction>> {
  if (macros === undefined || Array.isArray(macros)) {
    const functions = (macros ?? []).filter((macro): macro is AirflowPluginMacroFunction =>
      typeof macro === 'function',
    );
    const entries = functions.map((macro) => [macroFunctionName(macro, pluginName), macro] as const);
    if (new Set(entries.map(([name]) => name)).size !== entries.length) {
      throw new TypeError(`Airflow plugin "${pluginName}" macros must have unique function names.`);
    }
    return Object.freeze(Object.fromEntries(entries));
  }
  if (macros === null || typeof macros !== 'object') {
    throw new TypeError(`Airflow plugin "${pluginName}" macros must be an array or function map.`);
  }
  const entries: [string, AirflowPluginMacroFunction][] = [];
  for (const [name, macro] of Object.entries(macros)) {
    if (name.trim().length === 0 || typeof macro !== 'function') {
      throw new TypeError(`Airflow plugin "${pluginName}" macros must map non-empty names to functions.`);
    }
    entries.push([name, macro]);
  }
  return Object.freeze(Object.fromEntries(entries));
}

function macroFunctionName(macro: unknown, pluginName: string): string {
  if (typeof macro !== 'function') {
    throw new TypeError(`Airflow plugin "${pluginName}" macros must contain function references or names.`);
  }
  return requiredPluginString(macro.name, 'macro function name');
}

function comparePluginText(left: string, right: string): number {
  return left < right ? -1 : left > right ? 1 : 0;
}

function requiredPluginString(value: unknown, field: string): string {
  if (typeof value !== 'string' || value.trim().length === 0) {
    throw new TypeError(`Airflow plugin ${field} must be a non-empty string.`);
  }
  return value;
}

function normalizeStringList(
  values: readonly string[] | undefined,
  field: string,
  pluginName: string,
): readonly string[] {
  if (values === undefined) {
    return Object.freeze([]);
  }
  if (!Array.isArray(values)) {
    throw new TypeError(`Airflow plugin "${pluginName}" ${field} must be an array.`);
  }
  return Object.freeze(values.map((value) => requiredPluginString(value, field)));
}

function normalizeDescriptorList(
  values: readonly AirflowPluginDescriptor[] | undefined,
  field: string,
  pluginName: string,
): readonly AirflowPluginDescriptor[] {
  if (values === undefined) {
    return Object.freeze([]);
  }
  if (!Array.isArray(values)) {
    throw new TypeError(`Airflow plugin "${pluginName}" ${field} must be an array.`);
  }
  return Object.freeze(values.map((value, index) => {
    if (value === null || typeof value !== 'object' || Array.isArray(value)) {
      throw new TypeError(`Airflow plugin "${pluginName}" ${field}[${index}] must be an object.`);
    }
    const copy: unknown = JSON.parse(JSON.stringify(value));
    if (copy === null || typeof copy !== 'object' || Array.isArray(copy)) {
      throw new TypeError(`Airflow plugin "${pluginName}" ${field}[${index}] must be JSON serializable.`);
    }
    return deepFreeze(copy as Record<string, unknown>);
  }));
}

function deepFreeze<T>(value: T): T {
  if (typeof value !== 'object' || value === null || Object.isFrozen(value)) {
    return value;
  }
  for (const nested of Object.values(value)) {
    deepFreeze(nested);
  }
  return Object.freeze(value);
}
