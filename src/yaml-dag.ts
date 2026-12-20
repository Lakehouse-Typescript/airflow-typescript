import { dirname, extname } from 'node:path';
import { parseAllDocuments } from 'yaml';
import { getDefaultTimezone } from './config.js';
import { DAG } from './dag.js';
import { Task } from './task.js';
import { getYamlDagOperator, getYamlDagTaskHandler } from './yaml-dag-registry.js';
import { yamlDagOptions, yamlTaskOptions } from './yaml-dag-options.js';
import {
  compileYamlDagValue, resolveYamlDagArguments, staticYamlDagValue, yamlDagValueMarkers,
} from './yaml-dag-values.js';
import type { YamlDagValue } from './yaml-dag-values.js';

const schema = 'https://airflow.apache.org/schemas/dag/2026-10-30.json';
const contextNames = new Set((
  'conn dag dag_run data_interval_end data_interval_start outlet_events ds ds_nodash expanded_ti_count exception ' +
  'inlets inlet_events logical_date macros map_index_template outlets params partition_key partition_date ' +
  'prev_data_interval_start_success prev_data_interval_end_success prev_start_date_success prev_end_date_success ' +
  'reason run_id task task_reschedule_count task_instance task_instance_key_str task_state_store asset_state_store ' +
  'templates_dict test_mode ti triggering_asset_events try_number ts ts_nodash ts_nodash_with_tz var'
).split(' '));
const keywords = new Set((
  'False None True and as assert async await break class continue def del elif else except finally for from global ' +
  'if import in is lambda nonlocal not or pass raise return try while with yield'
).split(' '));

export function isYamlDagFile(path: string, extensions: ReadonlySet<string>): boolean {
  return extensions.has(extname(path).toLowerCase());
}

export function mightContainYamlDag(contents: Buffer): boolean {
  return /\$schema["']?\s*:\s*["']?https:\/\/airflow\.apache\.org\/schemas\/dag\//u.test(contents.toString('utf8'));
}

export function parseYamlDags(sourceFile: string, source: string): DAG[] {
  const documents = parseAllDocuments(source, {
    version: '1.1', uniqueKeys: true, merge: true, intAsBigInt: true,
    customTags: (tags) => tags.map((tag) =>
      typeof tag === 'object' && tag.tag === 'tag:yaml.org,2002:timestamp' && tag.collection === undefined
        ? { ...tag, resolve: (value: string) => value } : tag),
  });
  const parsed: { readonly index: number; readonly value: unknown }[] = [];
  for (const [index, document] of documents.entries()) {
    const problems = [...document.errors, ...document.warnings];
    if (problems.length > 0) {
      throw new Error(sourceFile + ' [document ' + (index + 1) + ']: ' + problems.map((error) => error.message).join('\n'));
    }
    if (document.contents === null) continue;
    try {
      const value = normalizeYaml(document.toJS({ mapAsMap: true, maxAliasCount: 100 }));
      if (value !== null) parsed.push({ index, value });
    } catch (error) {
      throw new Error(sourceFile + ' [document ' + (index + 1) + ']: ' + errorMessage(error), { cause: error });
    }
  }
  const dags: DAG[] = [];
  const ids = new Set<string>();
  const errors: string[] = [];
  for (const document of parsed) {
    try {
      if (!isRecord(document.value)) throw new TypeError('A DAG document must be an object.');
      const dag = buildYamlDag(document.value, dirname(sourceFile));
      if (ids.has(dag.dagId)) throw new Error('Duplicate DAG ID "' + dag.dagId + '".');
      ids.add(dag.dagId);
      dags.push(dag);
    } catch (error) {
      errors.push('document ' + (document.index + 1) + ': ' + errorMessage(error));
    }
  }
  if (errors.length > 0) throw new Error(sourceFile + ': ' + errors.join('\n'));
  return dags;
}

interface PreparedTask {
  readonly id: string;
  readonly definition: Readonly<Record<string, unknown>>;
  readonly values: Readonly<Record<string, YamlDagValue>>;
  readonly original: Readonly<Record<string, unknown>>;
  readonly dependencies: ReadonlySet<string>;
  readonly run: boolean;
  readonly uses: string;
}

function buildYamlDag(document: Readonly<Record<string, unknown>>, directory: string): DAG {
  if (document.$schema !== schema) {
    throw new Error('Unsupported or missing $schema. Expected ' + schema + '.');
  }
  const dagId = nonEmptyString(document.dag_id, 'dag_id');
  const templates = document.templates === undefined ? {} : document.templates;
  const tasks = document.tasks === undefined ? [] : document.tasks;
  if (!isRecord(templates)) throw new TypeError('templates must be an object.');
  if (!Array.isArray(tasks)) throw new TypeError('tasks must be a list.');
  const expandTask = createTaskTemplateExpander(templates);
  const prepared = new Map<string, PreparedTask>();
  for (const raw of tasks) {
    if (!isRecord(raw)) throw new TypeError('Each task must be an object.');
    const definition = expandTask(raw);
    const id = nonEmptyString(definition.id, 'task id');
    if (prepared.has(id)) throw new Error('Duplicate task ID "' + id + '".');
    const uses = definition.uses == null ? null : nonEmptyString(definition.uses, 'task uses');
    const run = definition.run != null;
    if (uses !== null && run) throw new Error('Task "' + id + '" cannot set both uses and run.');
    if (definition.with !== undefined && !isRecord(definition.with)) {
      throw new TypeError('Task "' + id + '" with must be an object.');
    }
    const inputs = run ? definition.run : definition.with === undefined ? {} : definition.with;
    if (!isRecord(inputs)) throw new TypeError('Task "' + id + '" inputs must be an object.');
    if (run && isRecord(definition.with) && Object.keys(definition.with).length > 0) {
      throw new Error('Task "' + id + '" must place its inputs under run.');
    }
    const needs = definition.needs === undefined ? [] : definition.needs;
    if (!Array.isArray(needs) || needs.some((need) => typeof need !== 'string' || need.length === 0)) {
      throw new TypeError('Task "' + id + '" needs must be a list of task IDs.');
    }
    const dependencies = new Set<string>(needs as string[]);
    const values: [string, YamlDagValue][] = [];
    for (const [name, value] of Object.entries(inputs)) {
      if (run && (!/^[_\p{ID_Start}][_\p{ID_Continue}]*$/u.test(name) || keywords.has(name) || contextNames.has(name))) {
        throw new Error('Task "' + id + '" has an invalid or reserved run argument "' + name + '".');
      }
      try {
        values.push([name, compileYamlDagValue(value, directory, dependencies, run ? 'run' : 'operator')]);
      } catch (error) {
        throw new Error('Task "' + id + '", argument "' + name + '": ' + errorMessage(error), { cause: error });
      }
    }
    prepared.set(id, {
      id, definition, values: Object.fromEntries(values), original: inputs, dependencies, run,
      uses: uses ?? 'EmptyOperator',
    });
  }

  const order = topologicalOrder(prepared);
  const timezone = document.timezone === undefined ? getDefaultTimezone() : nonEmptyString(document.timezone, 'timezone');
  const dagOptions = yamlDagOptions(document, directory);
  const built = new Map<string, Task<unknown>>();
  for (const id of order) {
    const task = prepared.get(id)!;
    try {
      const options = yamlTaskOptions(task.definition, timezone);
      let operator: Task<unknown>;
      let names: Readonly<Record<string, string>> = {};
      let templateFields: readonly string[] = [];
      if (task.run) {
        operator = new Task(id, getYamlDagTaskHandler(dagId, id), { ...options, operatorName: 'TaskFlow' });
      } else {
        const definition = getYamlDagOperator(task.uses);
        names = definition.argumentNames ?? {};
        templateFields = definition.templateFields;
        const templateFieldSet = new Set(templateFields);
        for (const field of definition.requiredFields ?? []) {
          if (!Object.hasOwn(task.values, field)) throw new Error('Missing required argument "' + field + '".');
        }
        const staticArguments: [string, unknown][] = [];
        const targetNames = new Set<string>();
        for (const [name, value] of Object.entries(task.values)) {
          const target = Object.hasOwn(names, name) ? names[name]! : name;
          if (targetNames.has(target)) throw new Error('Duplicate operator argument "' + target + '".');
          targetNames.add(target);
          if (!templateFieldSet.has(name)) {
            if (yamlDagValueMarkers(value).marked) {
              throw new Error('Value markers are only available on template field "' + name + '" when declared by the operator.');
            }
            staticArguments.push([name, staticYamlDagValue(value)]);
          }
        }
        operator = definition.create(id, options, Object.fromEntries(staticArguments), { dagId, timezone });
        if (!(operator instanceof Task) || operator.taskId !== id) {
          throw new TypeError('The operator factory must return an unbound Task with the requested ID.');
        }
      }
      const originalArguments = {
        ...operator.partialArguments,
        ...Object.fromEntries(Object.entries(task.original).map(([name, value]) =>
          [Object.hasOwn(names, name) ? names[name]! : name, value],
        )),
      };
      const resolved = operator.withArgumentResolver(
        (context, current) => resolveYamlDagArguments(
          task.values, names, originalArguments, current, context, (upstream) => built.get(upstream)?.multipleOutputs ?? false,
        ),
        originalArguments,
        templateFields.map((name) => Object.hasOwn(names, name) ? names[name]! : name),
      );
      for (const upstream of task.dependencies) resolved.dependsOn(built.get(upstream)!);
      built.set(id, resolved);
    } catch (error) {
      throw new Error('Task "' + id + '": ' + errorMessage(error), { cause: error });
    }
  }
  return new DAG({ dagId, tasks: [...built.values()], ...dagOptions });
}

function createTaskTemplateExpander(
  templates: Readonly<Record<string, unknown>>,
): (task: Readonly<Record<string, unknown>>) => Readonly<Record<string, unknown>> {
  const expanded = new Map<string, Readonly<Record<string, unknown>>>();
  const visiting = new Set<string>();
  const expand = (name: string): Readonly<Record<string, unknown>> => {
    const previous = expanded.get(name);
    if (previous !== undefined) return previous;
    if (visiting.has(name)) throw new Error('Template cycle involving "' + name + '".');
    if (visiting.size >= 200) throw new Error('Template inheritance is too deeply nested.');
    if (!Object.hasOwn(templates, name)) throw new Error('Unknown template "' + name + '".');
    const template = templates[name];
    if (!isRecord(template)) throw new TypeError('Template "' + name + '" must be an object.');
    visiting.add(name);
    let result: Readonly<Record<string, unknown>> = {};
    for (const parent of templateNames(template.extends)) result = mergeTask(result, expand(parent));
    const { extends: _extends, ...own } = template;
    result = mergeTask(result, own);
    visiting.delete(name);
    expanded.set(name, result);
    return result;
  };
  return (task) => {
    let result: Readonly<Record<string, unknown>> = {};
    for (const name of templateNames(task.extends)) result = mergeTask(result, expand(name));
    const { extends: _extends, ...own } = task;
    return mergeTask(result, own);
  };
}

function templateNames(value: unknown): readonly string[] {
  if (value == null) return [];
  if (typeof value === 'string') return [nonEmptyString(value, 'template name')];
  if (!Array.isArray(value) || value.some((name) => typeof name !== 'string' || name.length === 0)) {
    throw new TypeError('extends must be a template name or a list of template names.');
  }
  return value as string[];
}

function mergeTask(
  base: Readonly<Record<string, unknown>>, override: Readonly<Record<string, unknown>>,
): Readonly<Record<string, unknown>> {
  const result = { ...base };
  for (const [key, value] of Object.entries(override)) {
    const previous = result[key];
    const merged = (key === 'with' || key === 'run') && isRecord(previous) && isRecord(value)
      ? { ...previous, ...value } : value;
    Object.defineProperty(result, key, { value: merged, enumerable: true, configurable: true, writable: true });
  }
  return result;
}

function topologicalOrder(tasks: ReadonlyMap<string, PreparedTask>): readonly string[] {
  const remaining = new Map<string, number>();
  const downstream = new Map<string, string[]>();
  const ready: string[] = [];
  for (const [id, task] of tasks) {
    remaining.set(id, task.dependencies.size);
    if (task.dependencies.size === 0) ready.push(id);
    for (const upstream of task.dependencies) {
      if (!tasks.has(upstream)) throw new Error('Task "' + id + '" references unknown task "' + upstream + '".');
      const children = downstream.get(upstream) ?? [];
      children.push(id);
      downstream.set(upstream, children);
    }
  }
  const order: string[] = [];
  for (let index = 0; index < ready.length; index += 1) {
    const id = ready[index]!;
    order.push(id);
    for (const child of downstream.get(id) ?? []) {
      const count = remaining.get(child)! - 1;
      remaining.set(child, count);
      if (count === 0) ready.push(child);
    }
  }
  if (order.length !== tasks.size) {
    const unresolved = [...remaining].filter(([, count]) => count > 0).map(([id]) => id);
    throw new Error('Dependency cycle involving ' + unresolved.join(', ') + '.');
  }
  return order;
}

function normalizeYaml(value: unknown): unknown {
  const active = new Set<object>();
  let count = 0;
  const visit = (item: unknown, depth: number): unknown => {
    count += 1;
    if (depth > 200 || count > 1_000_000) throw new Error('YAML document is too deeply nested or too large.');
    if (typeof item === 'bigint') {
      const number = Number(item);
      if (!Number.isSafeInteger(number)) throw new RangeError('YAML integers must fit within the safe integer range.');
      return number;
    }
    if (item === null || typeof item === 'string' || typeof item === 'boolean' ||
        (typeof item === 'number' && Number.isFinite(item))) return item;
    if (item instanceof Date && !Number.isNaN(item.getTime())) return item.toISOString();
    if (typeof item !== 'object' || item === null || (!(item instanceof Map) && !Array.isArray(item))) {
      throw new TypeError('YAML values must be JSON-compatible.');
    }
    if (active.has(item)) throw new Error('YAML aliases cannot contain cycles.');
    active.add(item);
    try {
      if (Array.isArray(item)) return item.map((child) => visit(child, depth + 1));
      const entries: [string, unknown][] = [];
      for (const [key, child] of item as Map<unknown, unknown>) {
        if (typeof key !== 'string') throw new TypeError('YAML object keys must be strings.');
        entries.push([key, visit(child, depth + 1)]);
      }
      return Object.fromEntries(entries);
    } finally {
      active.delete(item);
    }
  };
  return visit(value, 0);
}

function nonEmptyString(value: unknown, name: string): string {
  if (typeof value !== 'string' || value.length === 0) throw new TypeError(name + ' must be a non-empty string.');
  return value;
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function errorMessage(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}
