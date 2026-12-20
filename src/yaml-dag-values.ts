import { readFileSync, realpathSync } from 'node:fs';
import { isAbsolute, relative, resolve, sep } from 'node:path';
import { getTaskSecretValues, recordRenderedTaskFields } from './context.js';
import { sanitizeRenderedFields } from './rendered-fields.js';
import type { Task } from './task.js';
import { createExplicitTaskTemplateRenderer } from './templates.js';
import type { TaskContext } from './types.js';

export type YamlDagValue =
  | { readonly kind: 'literal'; readonly value: unknown }
  | { readonly kind: 'file'; readonly value: string }
  | { readonly kind: 'template'; readonly source: string }
  | { readonly kind: 'xcom'; readonly taskId: string; readonly key: string }
  | { readonly kind: 'array'; readonly items: readonly YamlDagValue[] }
  | { readonly kind: 'object'; readonly entries: Readonly<Record<string, YamlDagValue>> };

export function compileYamlDagValue(
  value: unknown,
  directory: string,
  dependencies: Set<string>,
  mode: 'operator' | 'run',
  depth = 0,
): YamlDagValue {
  if (Array.isArray(value)) {
    return { kind: 'array', items: value.map((item) => compileYamlDagValue(item, directory, dependencies, mode, depth + 1)) };
  }
  if (!isRecord(value)) return { kind: 'literal', value };
  const keys = Object.keys(value);
  const reserved = keys.find((key) => key.startsWith('$'));
  if (reserved !== undefined) {
    if (keys.length !== 1) throw new Error('Reserved value markers must be the only key in their object.');
    const marker = value[reserved];
    if (reserved === '$const') return { kind: 'literal', value: marker };
    if (reserved === '$f' || reserved === '$file') {
      return { kind: 'file', value: readSiblingFile(directory, marker) };
    }
    if (reserved === '$t' || reserved === '$template') {
      if (mode === 'run') throw new Error('Templates are not supported in run arguments.');
      if (typeof marker === 'string') return { kind: 'template', source: marker };
      if (isRecord(marker) && Object.keys(marker).length === 1 &&
          (Object.hasOwn(marker, '$f') || Object.hasOwn(marker, '$file'))) {
        return { kind: 'template', source: readSiblingFile(directory, marker.$f ?? marker.$file) };
      }
      throw new Error('A template must be a string or a file reference.');
    }
    if (reserved === '$x' || reserved === '$xcom') {
      let taskId: unknown = marker;
      let key: unknown;
      if (isRecord(marker)) {
        if (Object.keys(marker).some((name) => name !== 'task' && name !== 'key')) {
          throw new Error('An XCom reference accepts only task and key.');
        }
        taskId = marker.task;
        key = marker.key;
      }
      if (typeof taskId !== 'string' || taskId.length === 0 ||
          (key != null && (typeof key !== 'string' || key.length === 0))) {
        throw new Error('An XCom reference requires a task ID and an optional non-empty key.');
      }
      if (mode === 'run' && (depth !== 0 || key != null)) {
        throw new Error('Run arguments accept only top-level XCom return values.');
      }
      dependencies.add(taskId);
      return { kind: 'xcom', taskId, key: key as string | null | undefined ?? 'return_value' };
    }
    throw new Error('Unknown value marker "' + reserved + '". Use $const for literal dollar-prefixed keys.');
  }
  return {
    kind: 'object',
    entries: Object.fromEntries(Object.entries(value).map(([key, item]) =>
      [key, compileYamlDagValue(item, directory, dependencies, mode, depth + 1)],
    )),
  };
}

export function yamlDagValueMarkers(value: YamlDagValue): { readonly marked: boolean; readonly rendered: boolean } {
  if (value.kind === 'literal') return { marked: false, rendered: false };
  if (value.kind === 'file') return { marked: true, rendered: false };
  if (value.kind === 'template' || value.kind === 'xcom') return { marked: true, rendered: true };
  const children = value.kind === 'array' ? value.items : Object.values(value.entries);
  const markers = children.map(yamlDagValueMarkers);
  return { marked: markers.some((marker) => marker.marked), rendered: markers.some((marker) => marker.rendered) };
}

export function staticYamlDagValue(value: YamlDagValue): unknown {
  if (value.kind === 'literal' || value.kind === 'file') return value.value;
  if (value.kind === 'array') return value.items.map(staticYamlDagValue);
  if (value.kind === 'object') {
    return Object.fromEntries(Object.entries(value.entries).map(([key, item]) => [key, staticYamlDagValue(item)]));
  }
  throw new Error('A runtime value cannot be used as a static argument.');
}

export async function resolveYamlDagArguments(
  values: Readonly<Record<string, YamlDagValue>>,
  names: Readonly<Record<string, string>>,
  originalArguments: Readonly<Record<string, unknown>>,
  task: Task<unknown>,
  context: TaskContext,
  hasMultipleOutputs: (taskId: string) => boolean,
): Promise<Readonly<Record<string, unknown>>> {
  let renderer: Awaited<ReturnType<typeof createExplicitTaskTemplateRenderer>> | undefined;
  const resolveValue = async (value: YamlDagValue, field: string): Promise<unknown> => {
    if (value.kind === 'literal' || value.kind === 'file') return value.value;
    if (value.kind === 'xcom') {
      const result = await context.xcom.pullAsync(value.taskId, value.key);
      if (result === undefined && value.key !== 'return_value' && !hasMultipleOutputs(value.taskId)) {
        throw new Error('XCom "' + value.key + '" was not found for task "' + value.taskId + '".');
      }
      return result ?? null;
    }
    if (value.kind === 'template') {
      renderer ??= await createExplicitTaskTemplateRenderer(task, context, originalArguments);
      return await renderer.render(field, value.source);
    }
    if (value.kind === 'array') {
      const items: unknown[] = [];
      for (const item of value.items) items.push(await resolveValue(item, field));
      return items;
    }
    const entries: [string, unknown][] = [];
    for (const [key, item] of Object.entries(value.entries)) entries.push([key, await resolveValue(item, field)]);
    return Object.fromEntries(entries);
  };
  const resolved: [string, unknown][] = [];
  const rendered: [string, unknown][] = [];
  for (const [name, value] of Object.entries(values)) {
    const field = Object.hasOwn(names, name) ? names[name]! : name;
    const result = await resolveValue(value, field);
    resolved.push([field, result]);
    if (yamlDagValueMarkers(value).rendered) rendered.push([field, result]);
  }
  if (rendered.length > 0) {
    await recordRenderedTaskFields(context, sanitizeRenderedFields(Object.fromEntries(rendered), [
      ...(renderer?.secrets() ?? []), ...getTaskSecretValues(context),
    ]));
  }
  return Object.freeze(Object.fromEntries(resolved));
}

function readSiblingFile(directory: string, path: unknown): string {
  if (typeof path !== 'string' || path.length === 0 || isAbsolute(path)) {
    throw new TypeError('A file reference must be a non-empty relative path.');
  }
  const root = realpathSync(directory);
  const filename = realpathSync(resolve(root, path));
  const location = relative(root, filename);
  if (location === '..' || location.startsWith('..' + sep) || isAbsolute(location)) {
    throw new Error('A file reference must stay within the YAML document directory.');
  }
  return readFileSync(filename, 'utf8');
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}
